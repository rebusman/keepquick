//go:build integration

package main

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunSweepsOrphanFiles(t *testing.T) {
	connStr := startMigrateServer(t)
	opsPort := freePort(t)
	dir := t.TempDir()
	setMigrateRunEnv(t, connStr, opsPort, map[string]string{
		"MIGRATE_ON_START":           "true",
		"FILESTORE_LOCAL_DIR":        dir,
		"DOWNLOAD_TIMEOUT":           "1s",
		"COMMAND_TIMEOUT":            "1s",
		"ORPHAN_FILE_MIN_AGE":        "1h",
		"ORPHAN_FILE_SWEEP_INTERVAL": "100ms",
		"WORKER_POLL_INTERVAL":       "1h",
		"WORKER_LEASE":               "2h",
	})
	logs := &lockedBuffer{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runApp(ctx, slog.New(slog.DiscardHandler), logs) }()
	db := openMigrateSQL(t, connStr)
	require.Eventually(t, func() bool {
		var n int
		scanErr := db.QueryRowContext(ctx,
			`SELECT count(*) FROM pg_tables WHERE tablename = 'meetings'`).Scan(&n)
		return scanErr == nil && n == 1
	}, 15*time.Second, 50*time.Millisecond)

	const (
		orphan = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		live   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		fresh  = "cccccccccccccccccccccccccccccccc"
	)
	old := time.Now().Add(-2 * time.Hour)
	for _, key := range []string{orphan, live, fresh} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte("rec"), 0o600))
	}
	for _, key := range []string{orphan, live} {
		require.NoError(t, os.Chtimes(filepath.Join(dir, key), old, old))
	}
	_, err := db.ExecContext(ctx, `
		WITH u AS (INSERT INTO users(platform, external_id) VALUES ('telegram', 'sweep') RETURNING id)
		INSERT INTO meetings(user_id, file_key, mime, size_bytes)
		SELECT id, $1, 'audio/ogg', 3 FROM u`, live)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, statErr := os.Stat(filepath.Join(dir, orphan))
		return errors.Is(statErr, fs.ErrNotExist)
	}, 15*time.Second, 50*time.Millisecond, "orphan file must be removed by the running app")
	time.Sleep(500 * time.Millisecond)
	_, err = os.Stat(filepath.Join(dir, live))
	require.NoError(t, err, "file of a live meeting must stay")
	_, err = os.Stat(filepath.Join(dir, fresh))
	require.NoError(t, err, "fresh file must stay")

	cancel()
	require.NoError(t, <-done)
	require.NotContains(t, logs.String(), "orphan file sweep failed")
}
