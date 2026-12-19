//go:build integration

package migrate_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/pressly/goose/v3/lock"
	"github.com/stretchr/testify/require"

	"keepquick/internal/infra/migrate"
)

func TestUpWaitsForMigrationLockWithinBudget(t *testing.T) {
	connStr := startServer(t)
	_, err := migrate.Up(t.Context(), connStr)
	require.NoError(t, err)
	db := openSQL(t, connStr)
	holder := holdMigrationLock(t, db)
	var holderPID int
	require.NoError(t, holder.QueryRowContext(t.Context(), `SELECT pg_backend_pid()`).Scan(&holderPID))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		version int64
		err     error
	}
	done := make(chan result, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		version, upErr := migrate.Up(ctx, connStr)
		done <- result{version: version, err: upErr}
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})

	require.Eventually(t, func() bool {
		var attempted bool
		queryErr := db.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid() AND pid <> $1
			AND query IN ('SELECT pg_try_advisory_lock($1)', 'SELECT pg_advisory_lock($1)')
		)`, holderPID).Scan(&attempted)
		return queryErr == nil && attempted
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, unlockMigration(t.Context(), holder))
	got := <-done
	require.NoError(t, got.err)
	require.Equal(t, int64(6), got.version)
	requireVersionRows(t, db, 7)
}

func TestMigrationLockDeadline(t *testing.T) {
	connStr := startServer(t)
	_, err := migrate.Up(t.Context(), connStr)
	require.NoError(t, err)
	db := openSQL(t, connStr)
	holder := holdMigrationLock(t, db)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_, err = migrate.Up(ctx, connStr)
	var migErr *migrate.Error
	require.ErrorAs(t, err, &migErr)
	require.Equal(t, "migration_timeout", migErr.Code)
	require.NotContains(t, err.Error(), connStr)

	require.NoError(t, unlockMigration(t.Context(), holder))
	retryCtx, retryCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer retryCancel()
	version, err := migrate.Up(retryCtx, connStr)
	require.NoError(t, err)
	require.Equal(t, int64(6), version)
}

func holdMigrationLock(t *testing.T, db *sql.DB) *sql.Conn {
	t.Helper()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(t.Context(), `SELECT pg_advisory_lock($1)`, lock.DefaultLockID)
	require.NoError(t, err)
	return conn
}

func unlockMigration(ctx context.Context, conn *sql.Conn) error {
	_, err := conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, lock.DefaultLockID)
	return err
}
