//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
)

func markFailed(t *testing.T, pool *pgxpool.Pool, jobID int64, attempts int) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`UPDATE jobs SET status = 'failed', attempts = $2, error_code = 'provider_unavailable',
		 error_message = 'временная ошибка', locked_until = NULL WHERE id = $1`, jobID, attempts)
	require.NoError(t, err)
}

func requeueInTx(
	ctx context.Context,
	tx *postgres.TxManager,
	jobs *postgres.JobRepository,
	owner, id int64,
) (domain.JobStatus, error) {
	var status domain.JobStatus
	err := tx.WithinTx(ctx, func(ctx context.Context) error {
		var requeueErr error
		status, requeueErr = jobs.Requeue(ctx, owner, id)
		return requeueErr
	})
	return status, err
}

func TestRequeueOwnerScope(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "requeue-owner")
	other := insertUser(t, pool, "telegram", "requeue-other")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	markFailed(t, pool, jobID, 3)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)

	for _, tc := range []struct {
		name   string
		caller int64
		id     int64
	}{
		{"чужая встреча", other, meetingID},
		{"отсутствующая встреча", owner, meetingID + 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := requeueInTx(ctx, tx, jobs, tc.caller, tc.id)
			require.ErrorIs(t, err, domain.ErrNotFound)
		})
	}

	var status string
	var attempts int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status, attempts FROM jobs WHERE id = $1`, jobID).Scan(&status, &attempts))
	require.Equal(t, "failed", status)
	require.Equal(t, 3, attempts)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID, 0)
}

func TestRequeueRejectsNonFailed(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "requeue-status-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)

	for _, status := range []domain.JobStatus{
		domain.StatusCreated, domain.StatusProcessing, domain.StatusTranscribed,
		domain.StatusSummarized, domain.StatusCompleted,
	} {
		t.Run(string(status), func(t *testing.T) {
			_, err := pool.Exec(ctx,
				`UPDATE jobs SET status = $1::job_status, attempts = 2,
				 locked_until = CASE WHEN $1::text IN ('processing', 'transcribed', 'summarized')
				                     THEN clock_timestamp() + interval '2 minutes' ELSE NULL END
				 WHERE id = $2`, string(status), jobID)
			require.NoError(t, err)

			got, err := requeueInTx(ctx, tx, jobs, owner, meetingID)
			require.ErrorIs(t, err, domain.ErrInvalidTransition)
			require.Equal(t, status, got, "прочитанный статус передаётся для ответа")

			var saved string
			var attempts int
			require.NoError(t, pool.QueryRow(ctx,
				`SELECT status, attempts FROM jobs WHERE id = $1`, jobID).Scan(&saved, &attempts))
			require.Equal(t, string(status), saved)
			require.Equal(t, 2, attempts)
			//nolint:contextcheck // тестовый helper использует t.Context().
			requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID, 0)
		})
	}
}

func TestRequeueResetsBudgetKeepsResults(t *testing.T) {
	require.True(t, domain.CanTransition(domain.StatusFailed, domain.StatusCreated),
		"переход, зашитый в SQL Requeue, должен быть в доменной машине")

	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "requeue-budget-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	markFailed(t, pool, jobID, 3)
	deadline := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	_, err := pool.Exec(ctx,
		`UPDATE jobs SET claim_id = 5, speech_operation_id = 'op-1', speech_deadline_at = $2,
		 next_run_at = clock_timestamp() + interval '1 hour' WHERE id = $1`, jobID, deadline)
	require.NoError(t, err)
	insertTranscript(t, pool, meetingID, "сохранённая транскрипция")
	insertSummary(t, pool, meetingID, "сохранённая выжимка")

	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	got, err := requeueInTx(ctx, tx, jobs, owner, meetingID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusCreated, got)

	var status string
	var attempts int
	var claimID int64
	var errorCode, errorMessage, operationID *string
	var speechDeadline, lockedUntil *time.Time
	var nextRunAt time.Time
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status, attempts, claim_id, error_code, error_message,
		        speech_operation_id, speech_deadline_at, locked_until, next_run_at
		 FROM jobs WHERE id = $1`, jobID).
		Scan(&status, &attempts, &claimID, &errorCode, &errorMessage,
			&operationID, &speechDeadline, &lockedUntil, &nextRunAt))
	require.Equal(t, "created", status)
	require.Zero(t, attempts, "ручной повтор начинает новый бюджет попыток")
	require.Equal(t, int64(5), claimID, "claim_id не сбрасывается")
	require.Nil(t, errorCode)
	require.Nil(t, errorMessage)
	require.Nil(t, operationID)
	require.Nil(t, speechDeadline)
	require.Nil(t, lockedUntil)
	require.False(t, nextRunAt.After(time.Now()), "задача сразу доступна воркеру")

	requireCount(
		t,
		pool,
		`SELECT count(*) FROM job_status_history WHERE job_id = $1 AND from_status = 'failed' AND to_status = 'created'`,
		jobID,
		1,
	)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID, 1)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 1)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingID, 1)
}

func TestRequeueRollbackKeepsState(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "requeue-rollback-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	markFailed(t, pool, jobID, 2)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)

	abort := errors.New("abort after requeue")
	err := tx.WithinTx(ctx, func(ctx context.Context) error {
		_, requeueErr := jobs.Requeue(ctx, owner, meetingID)
		require.NoError(t, requeueErr)
		return abort
	})
	require.ErrorIs(t, err, abort)

	var status string
	var attempts int
	var errorCode *string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT status, attempts, error_code FROM jobs WHERE id = $1`, jobID).
		Scan(&status, &attempts, &errorCode))
	require.Equal(t, "failed", status)
	require.Equal(t, 2, attempts)
	require.NotNil(t, errorCode)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID, 0)
}

func TestRequeueConcurrentSingleWinner(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "requeue-race-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	markFailed(t, pool, jobID, 4)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)

	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			<-start
			_, err := requeueInTx(ctx, tx, jobs, owner, meetingID)
			results <- err
		})
	}
	close(start)
	wg.Wait()
	close(results)

	winners, rejected := 0, 0
	for err := range results {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, domain.ErrInvalidTransition):
			rejected++
		default:
			t.Fatalf("неожиданная ошибка конкурентного повтора: %v", err)
		}
	}
	require.Equal(t, 1, winners, "только один запрос меняет статус")
	require.Equal(t, 1, rejected)
	requireCount(
		t,
		pool,
		`SELECT count(*) FROM job_status_history WHERE job_id = $1 AND from_status = 'failed' AND to_status = 'created'`,
		jobID,
		1,
	)
	var status string
	require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, jobID).Scan(&status))
	require.Equal(t, "created", status)
}
