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
	"keepquick/internal/usecase"
)

// heldCommitTx удерживает реальные изменения до разрешения коммита.
type heldCommitTx struct {
	inner   usecase.TxManager
	ready   chan struct{}
	release chan struct{}
}

func (h heldCommitTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	return h.inner.WithinTx(ctx, func(ctx context.Context) error {
		if err := fn(ctx); err != nil {
			return err
		}
		close(h.ready)
		select {
		case <-h.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

func waitForContendingTransaction(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		err := pool.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity
			WHERE application_name = 'retry-delete-contender'
			  AND datname = current_database()
			  AND cardinality(pg_blocking_pids(pid)) > 0
		)`).Scan(&blocked)
		require.NoError(t, err)
		if blocked {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("second operation did not block on the first transaction")
		}
	}
}

func TestRetryDeleteConcurrentCommitOrder(t *testing.T) {
	pool := startMigratedPool(t)
	for _, first := range []string{"retry", "delete"} {
		t.Run(first+" commits first", func(t *testing.T) {
			testRetryDeleteCommitOrder(t, pool, first)
		})
	}
}

func testRetryDeleteCommitOrder(t *testing.T, pool *pgxpool.Pool, first string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	config := pool.Config()
	config.ConnConfig.RuntimeParams["application_name"] = "retry-delete-contender"
	contender, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer contender.Close()

	owner := insertUser(t, pool, "telegram", first+"-delete-race")
	meetingID := insertKeyedMeeting(t, pool, owner, first+"-race-audio")
	jobID := insertJob(t, pool, meetingID)
	markFailed(t, pool, jobID, 3)
	insertTranscript(t, pool, meetingID, "saved transcript")
	insertSummary(t, pool, meetingID, "saved summary")
	insertHistory(t, pool, jobID)
	signal := &intakeSignal{}
	held := heldCommitTx{
		inner: postgres.NewTxManager(pool),
		ready: make(chan struct{}), release: make(chan struct{}),
	}
	retryPool, deletePool := pool, contender
	var retryTx, deleteTx usecase.TxManager = held, postgres.NewTxManager(contender)
	if first == "delete" {
		retryPool, deletePool = contender, pool
		retryTx, deleteTx = postgres.NewTxManager(contender), held
	}
	retry := usecase.NewRetryMeeting(postgres.NewJobRepository(retryPool), retryTx, signal)
	remove := usecase.NewDeleteMeeting(postgres.NewMeetingRepository(deletePool), deleteTx)
	var status domain.JobStatus
	var retryErr, deleteErr error
	retryCall := func() { status, retryErr = retry.RetryMeeting(ctx, owner, meetingID) }
	deleteCall := func() { deleteErr = remove.DeleteMeeting(ctx, owner, meetingID) }
	firstCall, secondCall := retryCall, deleteCall
	if first == "delete" {
		firstCall, secondCall = deleteCall, retryCall
	}
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	wg.Go(firstCall)
	select {
	case <-held.ready:
	case <-ctx.Done():
		t.Fatal("first transaction did not reach commit barrier")
	}
	wg.Go(secondCall)
	waitForContendingTransaction(ctx, t, pool)
	close(held.release)
	wg.Wait()

	require.NoError(t, deleteErr)
	if first == "retry" {
		require.NoError(t, retryErr)
		require.Equal(t, domain.StatusCreated, status)
		require.Equal(t, 1, signal.wakes)
	} else {
		require.ErrorIs(t, retryErr, domain.ErrNotFound)
		require.Zero(t, signal.wakes)
	}
	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingID, 0)
	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE id = $1`, jobID, 0)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID, 0)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 0)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingID, 0)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID, 1)
}
