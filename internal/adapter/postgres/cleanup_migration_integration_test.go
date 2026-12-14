//go:build integration

package postgres_test

import (
	"testing"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
)

func TestCleanupMigrationLifecycle(t *testing.T) {
	connStr := startServer(t)
	db := openSQL(t, connStr)
	ctx := t.Context()
	require.NoError(t, goose.SetDialect("postgres"))

	require.NoError(t, goose.UpTo(db, migrationsDir, 1))
	var owner, meetingID int64
	require.NoError(t, db.QueryRowContext(
		ctx,
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'cleanup-migration-owner') RETURNING id`,
	).Scan(&owner))
	require.NoError(t, db.QueryRowContext(
		ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'kept-file', 'audio/ogg', 0) RETURNING id`,
		owner,
	).Scan(&meetingID))
	require.NoError(t, goose.Up(db, migrationsDir))
	requireAppTables(t, db, appTableCount)
	var kept int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM meetings WHERE id = $1`, meetingID).Scan(&kept))
	require.Equal(t, 1, kept)

	_, err := db.ExecContext(ctx,
		`INSERT INTO file_cleanup_jobs (meeting_id, file_key, next_run_at)
		 SELECT $1, 'bulk-key-' || g, clock_timestamp() - interval '1 second' * g
		 FROM generate_series(1, 2000) AS g`, meetingID)
	require.NoError(t, err)
	rows, err := db.QueryContext(ctx,
		`EXPLAIN (ANALYZE)
		 SELECT id FROM file_cleanup_jobs
		 WHERE next_run_at <= clock_timestamp() AND (locked_until IS NULL OR locked_until <= clock_timestamp())
		 ORDER BY next_run_at
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		t.Log(line)
	}
	require.NoError(t, rows.Err())
	_, err = db.ExecContext(ctx, `DELETE FROM file_cleanup_jobs WHERE file_key LIKE 'bulk-key-%'`)
	require.NoError(t, err)

	_, err = db.ExecContext(ctx,
		`INSERT INTO file_cleanup_jobs (meeting_id, file_key) VALUES ($1, 'pending-key')`, meetingID)
	require.NoError(t, err)
	require.Error(t, goose.DownTo(db, migrationsDir, 1), "откат непустой очереди должен быть отклонён")
	var pending int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM file_cleanup_jobs WHERE file_key = 'pending-key'`).Scan(&pending))
	require.Equal(t, 1, pending)

	_, err = db.ExecContext(ctx, `DELETE FROM file_cleanup_jobs`)
	require.NoError(t, err)
	require.NoError(t, goose.DownTo(db, migrationsDir, 1))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM meetings WHERE id = $1`, meetingID).Scan(&kept))
	require.Equal(t, 1, kept)

	require.NoError(t, goose.Up(db, migrationsDir))
	require.NoError(t, goose.DownTo(db, migrationsDir, 0))
	requireAppTables(t, db, 0)
	require.NoError(t, goose.Up(db, migrationsDir))
	requireAppTables(t, db, appTableCount)
}
