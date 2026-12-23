//go:build integration

package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestMigrateUpPrintsVersion(t *testing.T) {
	connStr := startMigrateServer(t)
	lookup := func(key string) (string, bool) {
		if key == "DATABASE_URL" {
			return connStr, true
		}
		return "", false
	}
	logger := slog.New(slog.DiscardHandler)
	var out bytes.Buffer

	require.NoError(t, runMigrate(t.Context(), logger, []string{"up"}, lookup, &out))
	require.Contains(t, out.String(), "schema version 6")
	out.Reset()
	require.NoError(t, runMigrate(t.Context(), logger, []string{"up"}, lookup, &out))
	require.Contains(t, out.String(), "schema version 6")
	out.Reset()
	require.NoError(t, runMigrate(t.Context(), logger, []string{"status"}, lookup, &out))
	require.Equal(t, "1 applied\n2 applied\n3 applied\n4 applied\n5 applied\n6 applied\n", out.String())
	out.Reset()
	require.NoError(t, runMigrate(t.Context(), logger, []string{"down"}, lookup, &out))
	require.Contains(t, out.String(), "schema version 5")
}

func TestRunMigrateOnStart(t *testing.T) {
	t.Run("enabled creates schema before services", func(t *testing.T) {
		connStr := startMigrateServer(t)
		opsPort := freePort(t)
		setMigrateRunEnv(t, connStr, opsPort, map[string]string{
			"MIGRATE_ON_START":     "true",
			"WORKER_POLL_INTERVAL": "1h",
			"WORKER_LEASE":         "2h",
		})
		logs := &lockedBuffer{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- runApp(ctx, slog.New(slog.DiscardHandler), logs) }()

		opsURL := fmt.Sprintf("http://127.0.0.1:%d/readyz", opsPort)
		require.Eventually(t, func() bool {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, opsURL, nil)
			if err != nil {
				return false
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 15*time.Second, 50*time.Millisecond)

		db := openMigrateSQL(t, connStr)
		var version int64
		require.NoError(t, db.QueryRowContext(t.Context(),
			`SELECT max(version_id) FROM goose_db_version`).Scan(&version))
		require.Equal(t, int64(6), version)

		before := logs.String()
		cancel()
		require.NoError(t, <-done)
		require.Contains(t, before, `"action":"on-start"`)
		require.NotContains(t, before, "claim_failed")
		require.NotContains(t, before, "migration failed")
		require.Contains(t, logs.String(), "application stopped")
	})

	t.Run("disabled leaves schema empty", func(t *testing.T) {
		connStr := startMigrateServer(t)
		opsPort := freePort(t)
		setMigrateRunEnv(t, connStr, opsPort, nil)
		logs := &lockedBuffer{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- runApp(ctx, slog.New(slog.DiscardHandler), logs) }()

		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), "claim_failed")
		}, 15*time.Second, 50*time.Millisecond)

		cancel()
		require.NoError(t, <-done)
		db := openMigrateSQL(t, connStr)
		var count int
		require.NoError(t, db.QueryRowContext(t.Context(),
			`SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'jobs'`).Scan(&count))
		require.Zero(t, count)
		require.NotContains(t, logs.String(), `"action":"on-start"`)
	})

	t.Run("error stops startup before services", func(t *testing.T) {
		connStr := startMigrateServer(t)
		opsPort := freePort(t)
		db := openMigrateSQL(t, connStr)
		_, err := db.ExecContext(t.Context(), `CREATE TABLE users (id integer)`)
		require.NoError(t, err)
		setMigrateRunEnv(t, connStr, opsPort, map[string]string{"MIGRATE_ON_START": "true"})
		logs := &lockedBuffer{}

		err = runApp(t.Context(), slog.New(slog.DiscardHandler), logs)
		require.Error(t, err)
		require.Contains(t, logs.String(), "migration failed")
		require.Contains(t, logs.String(), `"error_code":"migration_failed"`)
		require.NotContains(t, logs.String(), "application stopped")
		listener, listenErr := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(opsPort)))
		require.NoError(t, listenErr)
		require.NoError(t, listener.Close())
	})
}

func startMigrateServer(t *testing.T) string {
	t.Helper()
	container, err := tcpostgres.Run(t.Context(), "postgres:16-alpine",
		tcpostgres.WithDatabase("keepquick"),
		tcpostgres.WithUsername("keepquick"),
		tcpostgres.WithPassword("keepquick"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, testcontainers.TerminateContainer(container))
	})
	connStr, err := container.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)
	return connStr
}

func openMigrateSQL(t *testing.T, connStr string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func setMigrateRunEnv(t *testing.T, connStr string, opsPort int, extra map[string]string) {
	t.Helper()
	base := map[string]string{
		"TELEGRAM_ENABLED":           "false",
		"VK_ENABLED":                 "true",
		"VK_GROUP_TOKEN":             "vk-token",
		"VK_CALLBACK_SECRET":         "vk-secret",
		"VK_CONFIRMATION_CODE":       "vk-confirm",
		"HTTP_ADDR":                  "127.0.0.1:0",
		"OPS_ADDR":                   net.JoinHostPort("127.0.0.1", strconv.Itoa(opsPort)),
		"DATABASE_URL":               connStr,
		"DB_QUERY_TIMEOUT":           "5s",
		"WORKER_POLL_INTERVAL":       "100ms",
		"WORKER_LEASE":               "2s",
		"SHUTDOWN_TIMEOUT":           "3s",
		"RECOVERY_INTERVAL":          "1h",
		"QUEUE_STATS_INTERVAL":       "1h",
		"FILE_CLEANUP_POLL_INTERVAL": "1h",
	}
	for key, value := range base {
		t.Setenv(key, value)
	}
	for key, value := range extra {
		t.Setenv(key, value)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
