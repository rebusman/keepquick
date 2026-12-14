//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// insertActiveJob создаёт задачу в активном статусе с арендой на заданный сдвиг:
// отрицательный сдвиг означает, что аренда уже истекла. Диагностические поля
// имитируют временную ошибку, сохранённую до успешного повторного захвата.
func insertActiveJob(
	t *testing.T,
	pool *pgxpool.Pool,
	meetingID int64,
	status domain.JobStatus,
	lease time.Duration,
) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO jobs (meeting_id, status, claim_id, attempts, locked_until, error_code, error_message)
		 VALUES ($1, $2, 7, 2, clock_timestamp() + make_interval(secs => $3), 'timeout', 'timeout')
		 RETURNING id`, meetingID, string(status), lease.Seconds()).Scan(&id)
	require.NoError(t, err)
	return id
}

func historyCount(t *testing.T, pool *pgxpool.Pool, jobID int64, from string) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT count(*) FROM job_status_history
		 WHERE job_id = $1 AND ($2 = '' OR from_status = $2::job_status)`, jobID, from).Scan(&n))
	return n
}

func TestReleaseExpiredReturnsAllActiveStatuses(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-owner")
	jobs := postgres.NewJobRepository(pool)
	queue := usecase.NewJobQueue(jobs, postgres.NewTxManager(pool), domain.RecoveryPolicy{})

	type recovered struct {
		id     int64
		status domain.JobStatus
	}
	var targets []recovered
	for _, status := range []domain.JobStatus{domain.StatusProcessing, domain.StatusTranscribed, domain.StatusSummarized} {
		meetingID := insertMeeting(t, pool, owner, nil)
		id := insertActiveJob(t, pool, meetingID, status, -time.Minute)
		insertHistory(t, pool, id)
		require.True(t, domain.CanTransition(status, domain.StatusCreated),
			"recovery transition %s → created missing in domain.CanTransition", status)
		targets = append(targets, recovered{id: id, status: status})
		if status == domain.StatusSummarized {
			insertTranscript(t, pool, meetingID, "транскрипция до аварии")
			insertSummary(t, pool, meetingID, "выжимка до аварии")
		}
		if status == domain.StatusProcessing {
			_, err := pool.Exec(
				ctx,
				`UPDATE jobs SET speech_operation_id = 'op-9', speech_deadline_at = clock_timestamp() + interval '1 hour'
				 WHERE id = $1`,
				id,
			)
			require.NoError(t, err)
		}
	}

	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Equal(t, len(targets), released)

	for _, target := range targets {
		var (
			status   string
			locked   *time.Time
			attempts int
			claimID  int64
			code     *string
			opID     *string
			ready    bool
		)
		err = pool.QueryRow(ctx,
			`SELECT status, locked_until, attempts, claim_id, error_code, speech_operation_id,
			        next_run_at <= clock_timestamp()
			 FROM jobs WHERE id = $1`, target.id,
		).Scan(&status, &locked, &attempts, &claimID, &code, &opID, &ready)
		require.NoError(t, err)
		require.Equal(t, "created", status)
		require.Nil(t, locked, "recovery must clear the lease")
		require.True(t, ready, "recovered job must be immediately claimable")
		require.Equal(t, 2, attempts, "recovery must not consume attempts")
		require.Equal(t, int64(7), claimID, "recovery must not reset claim_id")
		require.Equal(t, 1, historyCount(t, pool, target.id, string(target.status)),
			"exactly one history row from the previous status")
		require.Equal(t, 2, historyCount(t, pool, target.id, ""),
			"recovery must add exactly one history row")
		require.NotNil(t, code, "diagnostic fields must survive recovery")
		require.Equal(t, "timeout", *code)
		if target.status == domain.StatusProcessing {
			require.NotNil(t, opID, "speech operation pair must survive recovery")
			require.Equal(t, "op-9", *opID)
		}
	}
	requireCount(t, pool, `SELECT count(*) FROM transcripts`, nil, 1)
	requireCount(t, pool, `SELECT count(*) FROM summaries`, nil, 1)

	released, err = queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Zero(t, released)
	for _, target := range targets {
		require.Equal(t, 2, historyCount(t, pool, target.id, ""),
			"second recovery pass must not add history")
	}

	claimed, err := jobs.Claim(ctx, 10, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, len(targets))
	for _, job := range claimed {
		require.Equal(t, int64(8), job.ClaimID, "next claim must increase claim_id")
	}
}

func TestReleaseExpiredKeepsValidLeaseAndTerminalStatuses(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-untouched-owner")
	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool), domain.RecoveryPolicy{})

	leasedID := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, time.Hour)

	createdID := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
	_, err := pool.Exec(
		ctx,
		`UPDATE jobs SET next_run_at = clock_timestamp() + interval '1 hour' WHERE id = $1`,
		createdID,
	)
	require.NoError(t, err)
	failedID := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
	_, err = pool.Exec(
		ctx,
		`UPDATE jobs SET status = 'failed', error_code = 'timeout', error_message = 'timeout' WHERE id = $1`,
		failedID,
	)
	require.NoError(t, err)
	completedID := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
	_, err = pool.Exec(ctx, `UPDATE jobs SET status = 'completed' WHERE id = $1`, completedID)
	require.NoError(t, err)

	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Zero(t, released)

	status, locked := jobState(t, pool, leasedID)
	require.Equal(t, "processing", status)
	require.NotNil(t, locked, "valid lease must stay")
	require.Equal(t, 0, historyCount(t, pool, leasedID, ""))
	for _, id := range []int64{createdID, failedID, completedID} {
		got, _ := jobState(t, pool, id)
		switch id {
		case createdID:
			require.Equal(t, "created", got)
		case failedID:
			require.Equal(t, "failed", got)
		case completedID:
			require.Equal(t, "completed", got)
		}
		require.Equal(t, 0, historyCount(t, pool, id, ""), "untouched jobs must gain no history")
	}
	var nextRun time.Time
	require.NoError(t, pool.QueryRow(ctx, `SELECT next_run_at FROM jobs WHERE id = $1`, createdID).Scan(&nextRun))
	require.True(t, nextRun.After(time.Now().Add(30*time.Minute)),
		"future retry time of a created job must be preserved")
}

func TestReleaseExpiredBoundaryLease(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-boundary-owner")
	boundaryID := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusSummarized, 0)
	futureID := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusSummarized, time.Hour)

	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool), domain.RecoveryPolicy{})
	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, released)

	status, _ := jobState(t, pool, boundaryID)
	require.Equal(t, "created", status)
	status, locked := jobState(t, pool, futureID)
	require.Equal(t, "summarized", status)
	require.NotNil(t, locked)
	require.Equal(t, 0, historyCount(t, pool, futureID, ""))
}

func TestReleaseExpiredHistoryFailureRollsBack(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-rollback-owner")
	jobID := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusTranscribed, -time.Minute)
	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool), domain.RecoveryPolicy{})

	_, err := pool.Exec(ctx, `CREATE FUNCTION fail_history() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'forced history failure'; END;
		$$ LANGUAGE plpgsql`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx,
		`CREATE TRIGGER fail_history_trg BEFORE INSERT ON job_status_history
		 FOR EACH ROW WHEN (NEW.to_status = 'created') EXECUTE FUNCTION fail_history()`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TRIGGER fail_history_trg ON job_status_history`)
		_, _ = pool.Exec(context.Background(), `DROP FUNCTION fail_history`)
	})

	_, err = queue.RecoverJobs(ctx)
	require.Error(t, err)

	status, locked := jobState(t, pool, jobID)
	require.Equal(t, "transcribed", status, "status must roll back with the history failure")
	require.NotNil(t, locked, "lease must roll back with the history failure")
	require.Equal(t, 0, historyCount(t, pool, jobID, ""), "no partial history may appear")
	var attempts int
	require.NoError(t, pool.QueryRow(ctx, `SELECT attempts FROM jobs WHERE id = $1`, jobID).Scan(&attempts))
	require.Equal(t, 2, attempts)

	_, err = pool.Exec(ctx, `DROP TRIGGER fail_history_trg ON job_status_history`)
	require.NoError(t, err)
	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, released)
	require.Equal(t, 1, historyCount(t, pool, jobID, "transcribed"))
	status, _ = jobState(t, pool, jobID)
	require.Equal(t, "created", status)
}

func TestTwoRecoveriesReturnExpiredJobOnce(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-race-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertActiveJob(t, pool, meetingID, domain.StatusProcessing, -time.Minute)
	tx := postgres.NewTxManager(pool)

	type outcome struct {
		released int
		err      error
	}
	start := make(chan struct{})
	outcomes := make(chan outcome, 2)
	for range 2 {
		go func() {
			<-start
			queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), tx, domain.RecoveryPolicy{})
			n, err := queue.RecoverJobs(ctx)
			outcomes <- outcome{released: n, err: err}
		}()
	}
	close(start)

	var total int
	for range 2 {
		select {
		case got := <-outcomes:
			require.NoError(t, got.err)
			total += got.released
		case <-time.After(30 * time.Second):
			t.Fatal("concurrent RecoverJobs did not finish")
		}
	}
	require.Equal(t, 1, total, "exactly one recovery must return the expired job")

	status, locked := jobState(t, pool, jobID)
	require.Equal(t, "created", status)
	require.Nil(t, locked)
	require.Equal(t, 1, historyCount(t, pool, jobID, "processing"),
		"the returned lease must produce exactly one history row")
}

func TestRecoverySkipsRowHeldByHeartbeat(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-heartbeat-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertActiveJob(t, pool, meetingID, domain.StatusTranscribed, -time.Minute)
	queue := usecase.NewJobQueue(postgres.NewJobRepository(pool), postgres.NewTxManager(pool), domain.RecoveryPolicy{})

	heartbeat, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = heartbeat.Rollback(ctx) }()
	held := make(chan error, 1)
	go func() {
		_, lockErr := heartbeat.Exec(ctx, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, jobID)
		held <- lockErr
	}()
	require.NoError(t, <-held)

	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Zero(t, released, "recovery must skip the row locked by heartbeat")

	_, err = heartbeat.Exec(ctx,
		`UPDATE jobs SET locked_until = clock_timestamp() + interval '1 hour', updated_at = now() WHERE id = $1`, jobID)
	require.NoError(t, err)
	require.NoError(t, heartbeat.Commit(ctx))

	released, err = queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Zero(t, released)
	status, locked := jobState(t, pool, jobID)
	require.Equal(t, "transcribed", status)
	require.NotNil(t, locked, "heartbeat-extended lease must stay")
	require.Equal(t, 0, historyCount(t, pool, jobID, ""),
		"a lease extended by heartbeat must gain no recovery history")
}

func TestRecoveryFencesOldHandler(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-fencing-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)
	jobs := postgres.NewJobRepository(pool)
	results := postgres.NewResultRepository(pool)
	tx := postgres.NewTxManager(pool)
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{})

	claimed, err := jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	staleClaim := claimed[0].ClaimID

	_, err = pool.Exec(
		ctx,
		`UPDATE jobs SET locked_until = clock_timestamp() - interval '1 minute' WHERE id = $1`,
		jobID,
	)
	require.NoError(t, err)
	released, err := queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, released)

	require.ErrorIs(t, jobs.Extend(ctx, jobID, staleClaim, leaseTTL), domain.ErrLeaseLost)
	require.ErrorIs(
		t,
		jobs.Transition(
			ctx,
			jobID,
			staleClaim,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
		domain.ErrLeaseLost,
	)
	err = tx.WithinTx(ctx, func(ctx context.Context) error {
		if saveErr := results.SaveTranscript(
			ctx, meetingID, domain.Transcript{Text: "поздний результат", Provider: "mock"},
		); saveErr != nil {
			return saveErr
		}
		return jobs.Transition(
			ctx, jobID, staleClaim, domain.StatusProcessing, domain.StatusTranscribed, usecase.TransitionOpts{},
		)
	})
	require.ErrorIs(t, err, domain.ErrLeaseLost)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 0)

	claimed, err = jobs.Claim(ctx, 1, leaseTTL)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Greater(t, claimed[0].ClaimID, staleClaim, "new claim must increase claim_id")
	freshClaim := claimed[0].ClaimID

	require.ErrorIs(t, jobs.Extend(ctx, jobID, staleClaim, leaseTTL), domain.ErrLeaseLost)
	require.ErrorIs(
		t,
		jobs.Transition(
			ctx,
			jobID,
			staleClaim,
			domain.StatusProcessing,
			domain.StatusTranscribed,
			usecase.TransitionOpts{},
		),
		domain.ErrLeaseLost,
	)
	require.NoError(t, jobs.Extend(ctx, jobID, freshClaim, leaseTTL), "fresh claim must still extend the lease")

	var attempts int
	require.NoError(t, pool.QueryRow(ctx, `SELECT attempts FROM jobs WHERE id = $1`, jobID).Scan(&attempts))
	require.Zero(t, attempts)
	released, err = queue.RecoverJobs(ctx)
	require.NoError(t, err)
	require.Zero(t, released)
	require.Equal(t, 3, historyCount(t, pool, jobID, ""),
		"claim, recovery and the new claim are the only history rows")
}

func TestReleaseExpiredPlanUsesLeasedIndex(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "recovery-plan-owner")

	_, err := pool.Exec(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes)
		 SELECT $1, 'recovery-plan-'||g, 'audio/ogg', 0 FROM generate_series(1,20000) g`, owner)
	require.NoError(t, err)
	_, err = pool.Exec(ctx,
		`INSERT INTO jobs (meeting_id, status, locked_until, next_run_at)
		 SELECT m.id,
		        CASE WHEN m.id % 100 = 0 THEN 'transcribed'
		             WHEN m.id % 10 = 0 THEN 'processing'
		             WHEN m.id % 7 = 0 THEN 'failed'
		             WHEN m.id % 5 = 0 THEN 'created'
		             ELSE 'completed' END::job_status,
		        CASE WHEN m.id % 100 = 0 THEN clock_timestamp() - interval '1 minute'
		             WHEN m.id % 10 = 0 THEN clock_timestamp() + interval '1 hour'
		             ELSE NULL END::timestamptz,
		        clock_timestamp()
		 FROM meetings m`)
	require.NoError(t, err)

	rows, err := pool.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS)
		SELECT id FROM jobs
		WHERE status IN ('processing', 'transcribed', 'summarized')
		  AND locked_until <= clock_timestamp()
		FOR UPDATE SKIP LOCKED`)
	require.NoError(t, err)
	var plan strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	require.NoError(t, rows.Err())
	rows.Close()
	t.Logf("EXPLAIN recovery SELECT:\n%s", plan.String())
	require.Contains(t, plan.String(), "jobs_leased_idx",
		"выборка просроченных активных задач должна идти по частичному индексу jobs_leased_idx")
}
