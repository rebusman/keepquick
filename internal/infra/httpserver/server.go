// Package httpserver обслуживает приватные эксплуатационные эндпоинты независимо от ботов.
package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Options — проверки готовности и ограниченные таймауты сервера.
type Options struct {
	Database        func(context.Context) error
	LastTick        func() time.Time
	Now             func() time.Time
	QueryTimeout    time.Duration
	Freshness       time.Duration
	ShutdownTimeout time.Duration
	Metrics         http.Handler
}

// Server — эксплуатационный HTTP-сервер с собственным жизненным циклом.
type Server struct {
	http *http.Server
	opts Options
}

// New собирает маршруты и использует контекст приложения для определения готовности к остановке.
func New(app context.Context, opts Options) *Server {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	s := &Server{opts: opts}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeStatus(w, r, http.StatusOK, response{Status: "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) { s.ready(app, w, r) })
	mux.Handle("GET /metrics", opts.Metrics)
	const timeout = 5 * time.Second
	s.http = &http.Server{Handler: mux, ReadHeaderTimeout: timeout, ReadTimeout: timeout,
		WriteTimeout: opts.QueryTimeout + timeout, IdleTimeout: time.Minute}
	return s
}

// Handler отдаёт маршруты для внутрипроцессных проверок.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// Run обслуживает запросы до отмены, ждёт завершения и при необходимости закрывает активные соединения.
func (s *Server) Run(ctx context.Context, listener net.Listener) error {
	done := make(chan error, 1)
	go func() { done <- s.http.Serve(listener) }()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("ops serve: %w", err)
		}
		return nil
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.opts.ShutdownTimeout)
	defer cancel()
	err := s.http.Shutdown(shutdown)
	if err != nil {
		err = errors.Join(err, s.http.Close())
	}
	serveErr := <-done
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	if err != nil {
		return fmt.Errorf("ops shutdown: %w", err)
	}
	return nil
}

const statusFail = "fail"

type response struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

//nolint:contextcheck // Контекст запроса ограничивает проверку БД; app — только сигнал остановки.
func (s *Server) ready(app context.Context, w http.ResponseWriter, r *http.Request) {
	result := response{Status: statusFail}
	if app.Err() != nil {
		writeStatus(w, r, http.StatusServiceUnavailable, result)
		return
	}
	result.Checks = map[string]string{"database": "ok", "workers": "ok"}
	ctx, cancel := context.WithTimeout(r.Context(), s.opts.QueryTimeout)
	defer cancel()
	if err := s.opts.Database(ctx); err != nil {
		result.Checks["database"] = statusFail
	}
	tick := s.opts.LastTick()
	if tick.IsZero() || s.opts.Now().Sub(tick) > s.opts.Freshness {
		result.Checks["workers"] = statusFail
	}
	status := http.StatusServiceUnavailable
	if result.Checks["database"] == "ok" && result.Checks["workers"] == "ok" && app.Err() == nil {
		result.Status = "ok"
		status = http.StatusOK
	}
	writeStatus(w, r, status, result)
}

func writeStatus(w http.ResponseWriter, r *http.Request, code int, result response) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		_ = json.NewEncoder(w).Encode(result)
	}
}
