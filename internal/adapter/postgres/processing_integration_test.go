//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func insertNamedMeeting(t *testing.T, pool *pgxpool.Pool, owner int64, sourceName, mime string, size int64) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, source_name, mime, size_bytes)
		 VALUES ($1, 'sys-key', $2, $3, $4) RETURNING id`, owner, sourceName, mime, size).Scan(&id)
	require.NoError(t, err)
	return id
}

func jobState(t *testing.T, pool *pgxpool.Pool, jobID int64) (string, *time.Time) {
	t.Helper()
	var status string
	var lockedUntil *time.Time
	err := pool.QueryRow(t.Context(),
		`SELECT status, locked_until FROM jobs WHERE id = $1`, jobID).
		Scan(&status, &lockedUntil)
	require.NoError(t, err)
	return status, lockedUntil
}

func TestClaimMonotonicAndHistory(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "claim-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)

	claimed, err := jobs.Claim(ctx, 5, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, domain.StatusProcessing, claimed[0].Status)
	require.Equal(t, int64(1), claimed[0].ClaimID)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history`+
		` WHERE job_id = $1 AND from_status = 'created' AND to_status = 'processing'`, jobID, 1)

	require.NoError(
		t,
		jobs.Transition(ctx, jobID, 1, domain.StatusProcessing, domain.StatusCreated, usecase.TransitionOpts{}),
	)
	_, locked := jobState(t, pool, jobID)
	require.Nil(t, locked, "returning to created clears the lease")
	claimed, err = jobs.Claim(ctx, 5, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, int64(2), claimed[0].ClaimID, "claim_id must increase monotonically and never reset")
}

func TestClaimRestoresSpeechOperation(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "speech-owner")
	jobID := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
	jobs := postgres.NewJobRepository(pool)
	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	deadline := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	next := time.Now().Add(-time.Minute)
	tx := postgres.NewTxManager(pool)
	require.NoError(t, tx.WithinTx(ctx, func(ctx context.Context) error {
		return jobs.Transition(ctx, jobID, claimed[0].ClaimID, domain.StatusProcessing, domain.StatusCreated,
			usecase.TransitionOpts{
				SpeechPair: usecase.SpeechPairSet, SpeechOperationID: "speech-1", SpeechDeadlineAt: deadline,
				NextRunAt: &next,
			})
	}))
	restarted := postgres.NewJobRepository(pool)
	claimed, err = restarted.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, "speech-1", claimed[0].SpeechOperationID)
	require.True(t, deadline.Equal(claimed[0].SpeechDeadlineAt))
	require.Zero(t, claimed[0].Attempts)
}

type rollbackLeaseTx struct {
	inner usecase.TxManager
	cause error
}

func (tx rollbackLeaseTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	return tx.inner.WithinTx(ctx, func(txCtx context.Context) error {
		if err := fn(txCtx); err != nil {
			return err
		}
		return tx.cause
	})
}

func TestExtendLeaseRollback(t *testing.T) {
	pool := startMigratedPool(t)
	owner := insertUser(t, pool, "telegram", "lease-owner")
	id := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
	jobs := postgres.NewJobRepository(pool)
	claimed, err := jobs.Claim(t.Context(), 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	_, before := jobState(t, pool, id)
	require.NotNil(t, before)

	tx := rollbackLeaseTx{inner: postgres.NewTxManager(pool), cause: errors.New("force rollback")}
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{})
	err = queue.ExtendLease(t.Context(), id, claimed[0].ClaimID, 2*leaseTTL)
	_, after := jobState(t, pool, id)
	require.Equal(t, before, after)
	require.ErrorIs(t, err, tx.cause)
}

func TestExtendAndTransitionFencing(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "fencing-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)

	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	staleClaimID := claimed[0].ClaimID
	require.NoError(t, jobs.Transition(
		ctx, jobID, staleClaimID, domain.StatusProcessing, domain.StatusCreated, usecase.TransitionOpts{},
	))
	claimed, err = jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	claimID := claimed[0].ClaimID

	require.ErrorIs(t, jobs.Extend(ctx, jobID, staleClaimID, leaseTTL), domain.ErrLeaseLost)
	require.NoError(t, jobs.Extend(ctx, jobID, claimID, leaseTTL))

	require.ErrorIs(
		t,
		jobs.Transition(
			ctx,
			jobID,
			staleClaimID,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
		domain.ErrLeaseLost,
	)
	require.NoError(
		t,
		jobs.Transition(
			ctx,
			jobID,
			claimID,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
	)
	requireCount(
		t,
		pool,
		`SELECT count(*) FROM job_status_history WHERE job_id = $1 AND to_status = 'transcribed'`,
		jobID,
		1,
	)
}

func TestExpiredLeaseRejected(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "expired-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)

	claimed, err := jobs.Claim(ctx, 1, -time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1, "expired active job must be claimed exactly once")
	claimID := claimed[0].ClaimID

	claimed, err = jobs.Claim(ctx, 5, leaseTTL)
	require.NoError(t, err)
	require.Empty(t, claimed)
	status, _ := jobState(t, pool, jobID)
	require.Equal(t, "processing", status)

	require.ErrorIs(t, jobs.Extend(ctx, jobID, claimID, leaseTTL), domain.ErrLeaseLost)
	require.ErrorIs(
		t,
		jobs.Transition(
			ctx,
			jobID,
			claimID,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
		domain.ErrLeaseLost,
	)
}

func TestTransitionLeaseTerm(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "lease-term-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)

	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	claimID := claimed[0].ClaimID
	_, originalLease := jobState(t, pool, jobID)
	require.NotNil(t, originalLease)

	require.NoError(
		t,
		jobs.Transition(
			ctx,
			jobID,
			claimID,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
	)
	_, locked := jobState(t, pool, jobID)
	require.Equal(t, originalLease, locked, "intermediate transition preserves the deadline")

	require.NoError(
		t,
		jobs.Transition(
			ctx,
			jobID,
			claimID,
			domain.StatusTranscribed,
			domain.StatusSummarized,
			usecase.TransitionOpts{},
		),
	)
	_, locked = jobState(t, pool, jobID)
	require.Equal(t, originalLease, locked)

	require.NoError(
		t,
		jobs.Transition(ctx, jobID, claimID, domain.StatusSummarized, domain.StatusCompleted, usecase.TransitionOpts{}),
	)
	status, locked := jobState(t, pool, jobID)
	require.Equal(t, "completed", status)
	require.Nil(t, locked, "terminal transition clears the lease")

	failedMeetingID := insertMeeting(t, pool, owner, nil)
	failedJobID := insertJob(t, pool, failedMeetingID)
	claimed, err = jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.NoError(t, jobs.Transition(
		ctx, failedJobID, claimed[0].ClaimID, domain.StatusProcessing, domain.StatusFailed, usecase.TransitionOpts{},
	))
	status, locked = jobState(t, pool, failedJobID)
	require.Equal(t, "failed", status)
	require.Nil(t, locked, "failure clears the lease")
}

func TestTransitionOutsideDomainRejected(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "invalid-transition-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)

	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	claimID := claimed[0].ClaimID

	require.False(t, domain.CanTransition(domain.StatusProcessing, domain.StatusCompleted))
	require.ErrorIs(
		t,
		jobs.Transition(ctx, jobID, claimID, domain.StatusProcessing, domain.StatusCompleted, usecase.TransitionOpts{}),
		domain.ErrInvalidTransition,
	)
	requireCount(
		t,
		pool,
		`SELECT count(*) FROM job_status_history WHERE job_id = $1 AND to_status = 'completed'`,
		jobID,
		0,
	)
}

func TestResultUpsert(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "upsert-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	results := postgres.NewResultRepository(pool)

	require.NoError(
		t,
		results.SaveTranscript(ctx, meetingID, domain.Transcript{Text: "первая", Provider: "mock", Model: "mock"}),
	)
	require.NoError(
		t,
		results.SaveTranscript(ctx, meetingID, domain.Transcript{Text: "вторая", Provider: "mock", Model: "mock"}),
	)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 1)
	var text string
	require.NoError(t, pool.QueryRow(ctx, `SELECT text FROM transcripts WHERE meeting_id = $1`, meetingID).Scan(&text))
	require.Equal(t, "вторая", text)

	require.NoError(
		t,
		results.SaveSummary(ctx, meetingID, domain.Summary{Title: "T", Text: "первая", Provider: "mock"}),
	)
	require.NoError(
		t,
		results.SaveSummary(ctx, meetingID, domain.Summary{Title: "T", Text: "вторая", Provider: "mock"}),
	)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingID, 1)
}

func TestLoadForStep(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "load-step-owner")
	meetingID := insertNamedMeeting(t, pool, owner, "standup.ogg", "audio/ogg", 1234)
	results := postgres.NewResultRepository(pool)

	in, err := results.LoadForStep(ctx, meetingID)
	require.NoError(t, err)
	require.Equal(t, owner, in.Owner.ID)
	require.Equal(t, domain.PlatformTelegram, in.Owner.Platform)
	require.Equal(t, "sys-key", in.Audio.Key)
	require.Equal(t, "standup.ogg", in.Audio.SourceName)
	require.Equal(t, "ogg", in.Audio.Format)
	require.Equal(t, int64(1234), in.Audio.Size)
	require.Nil(t, in.Transcript)
	require.False(t, in.SummarySaved)

	require.NoError(
		t,
		results.SaveTranscript(
			ctx,
			meetingID,
			domain.Transcript{Text: "текст", Language: "ru", Provider: "mock", Model: "mock"},
		),
	)
	in, err = results.LoadForStep(ctx, meetingID)
	require.NoError(t, err)
	require.NotNil(t, in.Transcript)
	require.Equal(t, "текст", in.Transcript.Text)
	require.Equal(t, "mock", in.Transcript.Provider)
	require.False(t, in.SummarySaved)

	require.NoError(t, results.SaveSummary(ctx, meetingID, domain.Summary{
		Title: "T", Text: "S", Provider: "mock",
		KeyPoints: []string{"пункт"}, Decisions: []string{"решение"}, ActionItems: []string{"задача"},
	}))
	in, err = results.LoadForStep(ctx, meetingID)
	require.NoError(t, err)
	require.True(t, in.SummarySaved)
	require.NotNil(t, in.Summary)
	require.Equal(t, "T", in.Summary.Title)
	require.Equal(t, "S", in.Summary.Text)
	require.Equal(t, "mock", in.Summary.Provider)
	require.Equal(t, []string{"пункт"}, in.Summary.KeyPoints)
	require.Equal(t, []string{"решение"}, in.Summary.Decisions)
	require.Equal(t, []string{"задача"}, in.Summary.ActionItems)
}

func TestResultForDeletedMeeting(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	results := postgres.NewResultRepository(pool)

	require.ErrorIs(
		t,
		results.SaveTranscript(ctx, 999999, domain.Transcript{Text: "x", Provider: "mock"}),
		domain.ErrNotFound,
	)
	require.ErrorIs(
		t,
		results.SaveSummary(ctx, 999999, domain.Summary{Title: "T", Text: "S", Provider: "mock"}),
		domain.ErrNotFound,
	)
	_, err := results.LoadForStep(ctx, 999999)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestRollbackResultTransitionHistory(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "rollback-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)
	results := postgres.NewResultRepository(pool)
	tx := postgres.NewTxManager(pool)

	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	claimID := claimed[0].ClaimID
	historyBefore := countHistory(t, pool, jobID)

	err = tx.WithinTx(ctx, func(ctx context.Context) error {
		if saveErr := results.SaveTranscript(
			ctx,
			meetingID,
			domain.Transcript{Text: "откат", Provider: "mock"},
		); saveErr != nil {
			return saveErr
		}
		return jobs.Transition(
			ctx,
			jobID,
			claimID+100,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		)
	})
	require.ErrorIs(t, err, domain.ErrLeaseLost)

	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 0)
	status, _ := jobState(t, pool, jobID)
	require.Equal(t, "processing", status)
	require.Equal(t, historyBefore, countHistory(t, pool, jobID))
}

func countHistory(t *testing.T, pool *pgxpool.Pool, jobID int64) int {
	t.Helper()
	var n int
	require.NoError(
		t,
		pool.QueryRow(t.Context(), `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobID).Scan(&n),
	)
	return n
}
