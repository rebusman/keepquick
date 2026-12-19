package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/notifier"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/config"
	"keepquick/internal/infra/httpserver"
	"keepquick/internal/infra/metrics"
)

func TestOpsLifecycleWithoutVK(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reservation, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := reservation.Addr().String()
	require.NoError(t, reservation.Close())
	w := worker.New(emptyQueue{started: make(chan struct{}, 10)}, nil, worker.Options{
		Count: 1, PollInterval: time.Hour, Lease: time.Minute, StepTimeout: time.Minute,
	})
	m := metrics.New()
	runtime := &diagnosticsRuntime{addr: addr, opts: httpserver.Options{
		Database: func(context.Context) error { return nil }, LastTick: w.LastTick,
		QueryTimeout: time.Second, Freshness: time.Hour, ShutdownTimeout: time.Second, Metrics: m.Handler(),
	}}
	done := make(chan error, 1)
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	go func() { done <- runBots(ctx, config.Bots{}, nil, w, nil, nil, log, runtime, notifier.New(nil)) }()
	client := &http.Client{Timeout: time.Second}
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		require.Eventually(t, func() bool {
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
			if reqErr != nil {
				return false
			}
			resp, requestErr := client.Do(req)
			if requestErr != nil {
				return false
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			return resp.StatusCode == http.StatusOK
		}, 5*time.Second, time.Millisecond)
	}
	cancel()
	require.NoError(t, <-done)
	require.Contains(t, logs.String(), "application stopped")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", addr)
	require.NoError(t, err, "ops listener must be closed before Run returns")
	require.NoError(t, listener.Close())
}

func TestCallbackDoesNotServeOps(t *testing.T) {
	server, _ := vkServer(t.Context(), config.Bots{CommandTimeout: time.Second}, nil, slog.New(slog.DiscardHandler))
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		response := httptest.NewRecorder()
		server.Handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusNotFound, response.Code)
	}
}
