//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
)

func insertCleanupJob(t *testing.T, pool *pgxpool.Pool, meetingID int64, fileKey string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO file_cleanup_jobs (meeting_id, file_key) VALUES ($1, $2) RETURNING id`,
		meetingID, fileKey).Scan(&id)
	require.NoError(t, err)
	return id
}

func completeInTx(
	ctx context.Context,
	tx *postgres.TxManager,
	repo *postgres.CleanupRepository,
	id, claimID int64,
) error {
	return tx.WithinTx(ctx, func(ctx context.Context) error {
		return repo.Complete(ctx, id, claimID)
	})
}

func postponeInTx(
	ctx context.Context,
	tx *postgres.TxManager,
	repo *postgres.CleanupRepository,
	id, claimID int64,
	next time.Time,
) error {
	return tx.WithinTx(ctx, func(ctx context.Context) error {
		return repo.Postpone(ctx, id, claimID, next)
	})
}

func TestCleanupQueueFencingAndExpiry(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	jobID := insertCleanupJob(t, pool, 42, "fencing-key")
	repo := postgres.NewCleanupRepository(pool)
	tx := postgres.NewTxManager(pool)

	job, ok, err := repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, jobID, job.ID)
	require.Equal(t, int64(42), job.MeetingID)
	require.Equal(t, "fencing-key", job.FileKey)
	require.Equal(t, int64(1), job.ClaimID)

	_, ok, err = postgres.NewCleanupRepository(pool).Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.False(t, ok)

	require.ErrorIs(t, completeInTx(ctx, tx, repo, jobID, 0), domain.ErrLeaseLost)
	require.ErrorIs(t, postponeInTx(ctx, tx, repo, jobID, 0, time.Now()), domain.ErrLeaseLost)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE id = $1`, jobID, 1)

	_, err = pool.Exec(ctx,
		`UPDATE file_cleanup_jobs SET locked_until = clock_timestamp() - interval '1 second' WHERE id = $1`, jobID)
	require.NoError(t, err)
	job, ok, err = repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(2), job.ClaimID)

	require.ErrorIs(t, completeInTx(ctx, tx, repo, jobID, 1), domain.ErrLeaseLost)

	next := time.Now().Add(30 * time.Second).Truncate(time.Microsecond)
	require.NoError(t, postponeInTx(ctx, tx, repo, jobID, 2, next))
	var lockedUntil *time.Time
	var nextRunAt time.Time
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT locked_until, next_run_at FROM file_cleanup_jobs WHERE id = $1`, jobID).
		Scan(&lockedUntil, &nextRunAt))
	require.Nil(t, lockedUntil)
	require.True(t, nextRunAt.Equal(next))
	_, ok, err = repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.False(t, ok, "задание ждёт next_run_at")

	_, err = pool.Exec(ctx,
		`UPDATE file_cleanup_jobs SET next_run_at = clock_timestamp() - interval '1 second' WHERE id = $1`, jobID)
	require.NoError(t, err)
	job, ok, err = repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(3), job.ClaimID)
	require.NoError(t, completeInTx(ctx, tx, repo, jobID, 3))
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE id = $1`, jobID, 0)
	_, ok, err = repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestCleanupQueueConcurrentClaimSingleWinner(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	insertCleanupJob(t, pool, 42, "race-key")

	start := make(chan struct{})
	results := make(chan bool, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			<-start
			_, ok, err := postgres.NewCleanupRepository(pool).Claim(ctx, leaseTTL)
			require.NoError(t, err)
			results <- ok
		})
	}
	close(start)
	wg.Wait()
	close(results)
	winners := 0
	for ok := range results {
		if ok {
			winners++
		}
	}
	require.Equal(t, 1, winners, "одно задание захватывает только один обработчик")
}

func TestCleanupQueueRestartPicksExpiredLease(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	jobID := insertCleanupJob(t, pool, 42, "restart-key")
	repo := postgres.NewCleanupRepository(pool)
	tx := postgres.NewTxManager(pool)

	_, ok, err := repo.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.True(t, ok)

	restarted := postgres.NewCleanupRepository(pool)
	_, ok, err = restarted.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.False(t, ok)

	_, err = pool.Exec(ctx,
		`UPDATE file_cleanup_jobs SET locked_until = clock_timestamp() - interval '1 second' WHERE id = $1`, jobID)
	require.NoError(t, err)
	job, ok, err := restarted.Claim(ctx, leaseTTL)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(2), job.ClaimID)

	require.NoError(t, completeInTx(ctx, tx, restarted, jobID, job.ClaimID))
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE id = $1`, jobID, 0)
}
