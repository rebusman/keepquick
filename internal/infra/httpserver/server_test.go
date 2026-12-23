package httpserver_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/infra/httpserver"
)

func TestOperationalRoutes(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name          string
		dbErr         error
		tick          time.Time
		stop, timeout bool
		status        int
	}{
		{name: "ready", tick: now, status: 200},
		{name: "database error", dbErr: errors.New("secret-driver"), tick: now, status: 503},
		{name: "database timeout", tick: now, timeout: true, status: 503},
		{name: "before first tick", status: 503},
		{name: "stalled dispatcher", tick: now.Add(-time.Hour), status: 503},
		{name: "freshness boundary", tick: now.Add(-time.Minute), status: 200},
		{name: "shutdown", tick: now, stop: true, status: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			s := httpserver.New(app, httpserver.Options{
				Database: func(ctx context.Context) error {
					calls++
					if _, ok := ctx.Deadline(); !ok {
						t.Error("missing database timeout")
					}
					if tc.timeout {
						<-ctx.Done()
						return ctx.Err()
					}
					return tc.dbErr
				},
				LastTick:        func() time.Time { return tc.tick },
				Now:             func() time.Time { return now },
				QueryTimeout:    time.Millisecond,
				Freshness:       time.Minute,
				ShutdownTimeout: time.Second,
				Metrics: http.HandlerFunc(
					func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) },
				),
			})
			if tc.stop {
				cancel()
			}
			checkOperationalRequests(t, s, tc.status, tc.stop, &calls)
			for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
				r := httptest.NewRecorder()
				s.Handler().ServeHTTP(r, httptest.NewRequest(http.MethodPost, path, nil))
				require.Equal(t, http.StatusMethodNotAllowed, r.Code)
			}
		})
	}
}

func TestServerShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := httpserver.New(ctx, httpserver.Options{ShutdownTimeout: time.Second, Metrics: http.NotFoundHandler()})
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, listener) }()
	cancel()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = listener.Close(); err == nil {
		t.Fatal("listener remained open")
	}
}

func checkOperationalRequests(t *testing.T, s *httpserver.Server, status int, stopped bool, calls *int) {
	t.Helper()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
			before := *calls
			r := httptest.NewRecorder()
			s.Handler().ServeHTTP(r, httptest.NewRequest(method, path, nil))
			want := http.StatusOK
			if path == "/readyz" {
				want = status
			}
			require.Equal(t, want, r.Code)
			if path != "/readyz" || stopped {
				require.Equal(t, before, *calls)
			}
			require.NotContains(t, r.Body.String(), "secret")
			if method == http.MethodHead {
				require.Empty(t, r.Body.String())
			}
		}
	}
}
