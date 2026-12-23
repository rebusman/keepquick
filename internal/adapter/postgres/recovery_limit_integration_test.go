//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func recoveryReturns(t *testing.T, pool *pgxpool.Pool, id int64) int64 {
	t.Helper()
	var n int64
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT recovery_returns FROM jobs WHERE id = $1`, id).Scan(&n))
	return n
}

func TestRecoveryLimitBoundaryAndRetry(t *testing.T) {
	pool := startMigratedPool(t)
	owner := insertUser(t, pool, "telegram", "recovery-limit")
	other := insertUser(t, pool, "telegram", "recovery-limit-other")
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{MaxReturns: 2})
	for _, from := range []domain.JobStatus{domain.StatusProcessing, domain.StatusTranscribed, domain.StatusSummarized} {
		t.Run(string(from), func(t *testing.T) {
			ctx := t.Context()
			meetingID := insertMeeting(t, pool, owner, nil)
			id := insertActiveJob(t, pool, meetingID, from, -time.Minute)
			insertTranscript(t, pool, meetingID, "saved transcript")
			insertSummary(t, pool, meetingID, "saved summary")
			_, err := pool.Exec(ctx, `UPDATE jobs SET recovery_returns = 1,
			 speech_operation_id = 'saved-op', speech_deadline_at = '2030-01-01' WHERE id = $1`, id)
			require.NoError(t, err)
			n, err := queue.RecoverJobs(ctx)
			require.NoError(t, err)
			require.Equal(t, 1, n, "the Nth return is still allowed")
			require.Equal(t, int64(2), recoveryReturns(t, pool, id))
			status, locked := jobState(t, pool, id)
			require.Equal(t, "created", status)
			require.Nil(t, locked)
			_, err = pool.Exec(ctx, `UPDATE jobs SET status = $2, locked_until = clock_timestamp() - interval '1 minute'
			 WHERE id = $1`, id, string(from))
			require.NoError(t, err)
			n, err = queue.RecoverJobs(ctx)
			require.NoError(t, err)
			require.Zero(t, n, "failed jobs must not wake the processing queue")
			require.True(t, domain.CanTransition(from, domain.StatusFailed))
			assertRecoveryLimitFailed(t, pool, id)
			requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 1)
			requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingID, 1)
			n, err = queue.RecoverJobs(ctx)
			require.NoError(t, err)
			require.Zero(t, n)
			require.Equal(t, 2, historyCount(t, pool, id, ""), "repeated recovery must not add history")
			_, err = requeueInTx(ctx, tx, jobs, other, meetingID)
			require.ErrorIs(t, err, domain.ErrNotFound)
			require.Equal(t, int64(2), recoveryReturns(t, pool, id), "another owner cannot reset the counter")
			_, err = requeueInTx(ctx, tx, jobs, owner, meetingID)
			require.NoError(t, err)
			require.Zero(t, recoveryReturns(t, pool, id), "manual retry starts a new recovery budget")
			_, err = pool.Exec(ctx, `UPDATE jobs SET status = 'completed' WHERE id = $1`, id)
			require.NoError(t, err)
		})
	}
}

func assertRecoveryLimitFailed(t *testing.T, pool *pgxpool.Pool, id int64) {
	t.Helper()
	var status, code, message, operation string
	var attempts int
	var claim, returns int64
	var locked *time.Time
	var deadline time.Time
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT status, error_code, error_message, attempts, claim_id, recovery_returns,
		 locked_until, speech_operation_id, speech_deadline_at FROM jobs WHERE id = $1`, id).
		Scan(&status, &code, &message, &attempts, &claim, &returns, &locked, &operation, &deadline))
	require.Equal(t, "failed", status)
	require.Equal(t, "recovery_limit_exceeded", code)
	require.Equal(t, code, message)
	require.Equal(t, 2, attempts)
	require.Equal(t, int64(7), claim)
	require.Equal(t, int64(2), returns)
	require.Nil(t, locked)
	require.Equal(t, "saved-op", operation)
	require.True(t, deadline.Equal(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)))
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1
	 AND to_status = 'failed' AND error_code = 'recovery_limit_exceeded'`, id, 1)
}

func TestRecoveryLimitZeroAllowsRepeatedReturns(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "unlimited-recovery")
	id := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, -time.Minute)
	_, err := pool.Exec(ctx, `UPDATE jobs SET recovery_returns = 100 WHERE id = $1`, id)
	require.NoError(t, err)
	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool), domain.RecoveryPolicy{})
	for want := int64(101); want <= 103; want++ {
		n, recoverErr := queue.RecoverJobs(ctx)
		require.NoError(t, recoverErr)
		require.Equal(t, 1, n)
		require.Equal(t, want, recoveryReturns(t, pool, id))
		_, err = pool.Exec(ctx, `UPDATE jobs SET status = 'processing',
		 locked_until = clock_timestamp() - interval '1 minute' WHERE id = $1`, id)
		require.NoError(t, err)
	}
}

func TestRecoveryLimitHistoryFailureRollsBackBatch(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "limit-rollback")
	returned := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, -time.Minute)
	failed := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusSummarized, -time.Minute)
	_, err := pool.Exec(ctx, `UPDATE jobs SET recovery_returns = 2 WHERE id = $1`, failed)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `CREATE FUNCTION fail_limit_history() RETURNS trigger AS $$
	 BEGIN RAISE EXCEPTION 'forced limit history failure'; END; $$ LANGUAGE plpgsql`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `CREATE TRIGGER fail_limit_history_trg BEFORE INSERT ON job_status_history
	 FOR EACH ROW WHEN (NEW.to_status = 'failed') EXECUTE FUNCTION fail_limit_history()`)
	require.NoError(t, err)
	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool),
		domain.RecoveryPolicy{MaxReturns: 2})
	n, err := queue.RecoverJobs(ctx)
	require.Error(t, err)
	require.Zero(t, n)
	require.Zero(t, recoveryReturns(t, pool, returned), "return counter must roll back")
	require.Equal(t, int64(2), recoveryReturns(t, pool, failed))
	for _, id := range []int64{returned, failed} {
		status, locked := jobState(t, pool, id)
		require.Contains(t, []string{"processing", "summarized"}, status)
		require.NotNil(t, locked)
		require.Zero(t, historyCount(t, pool, id, ""))
	}
}

func TestRecoveryLimitConcurrentFailureOnce(t *testing.T) {
	pool := startMigratedPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner := insertUser(t, pool, "telegram", "limit-concurrent")
	id := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, -time.Minute)
	_, err := pool.Exec(ctx, `UPDATE jobs SET recovery_returns = 1 WHERE id = $1`, id)
	require.NoError(t, err)
	var wg sync.WaitGroup
	start := make(chan struct{})
	errors := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			<-start
			queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool),
				domain.RecoveryPolicy{MaxReturns: 1})
			_, recoverErr := queue.RecoverJobs(ctx)
			errors <- recoverErr
		})
	}
	close(start)
	wg.Wait()
	for range 2 {
		require.NoError(t, <-errors)
	}
	status, locked := jobState(t, pool, id)
	require.Equal(t, "failed", status)
	require.Nil(t, locked)
	require.Equal(t, int64(1), recoveryReturns(t, pool, id))
	require.Equal(t, 1, historyCount(t, pool, id, ""))
}

func TestRecoveryCounterMigrationLifecycle(t *testing.T) {
	db := openSQL(t, startServer(t))
	ctx := t.Context()
	require.NoError(t, goose.SetDialect("postgres"))
	require.NoError(t, goose.UpTo(db, migrationsDir, 2))
	var owner, meeting, job int64
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'counter-migration') RETURNING id`).Scan(&owner))
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes)
		 VALUES ($1, 'kept-counter-file', 'audio/ogg', 0) RETURNING id`, owner).Scan(&meeting))
	require.NoError(t, db.QueryRowContext(ctx,
		`INSERT INTO jobs (meeting_id, attempts, claim_id) VALUES ($1, 2, 7) RETURNING id`, meeting).Scan(&job))
	require.NoError(t, goose.Up(db, migrationsDir))
	var returns, attempts, claim int64
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT recovery_returns, attempts, claim_id FROM jobs WHERE id = $1`, job).Scan(&returns, &attempts, &claim))
	require.Zero(t, returns)
	require.Equal(t, int64(2), attempts)
	require.Equal(t, int64(7), claim)
	_, err := db.ExecContext(ctx, `UPDATE jobs SET recovery_returns = -1 WHERE id = $1`, job)
	require.Error(t, err, "negative counter must be rejected")
	_, err = db.ExecContext(ctx, `UPDATE jobs SET recovery_returns = 3 WHERE id = $1`, job)
	require.NoError(t, err)
	require.NoError(t, goose.DownTo(db, migrationsDir, 2))
	var columns int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.columns
	 WHERE table_schema = 'public' AND table_name = 'jobs' AND column_name = 'recovery_returns'`).Scan(&columns))
	require.Zero(t, columns)
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT attempts, claim_id FROM jobs WHERE id = $1`, job).Scan(&attempts, &claim))
	require.Equal(t, int64(2), attempts)
	require.Equal(t, int64(7), claim)
	require.NoError(t, goose.Up(db, migrationsDir))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT recovery_returns FROM jobs WHERE id = $1`, job).Scan(&returns))
	require.Zero(t, returns)
}
