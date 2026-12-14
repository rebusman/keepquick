//go:build integration

package e2e_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type claimObservation struct {
	jobs []domain.Job
	err  error
}

// claimGate удерживает реальную транзакцию после захвата, чтобы второй воркер
// проверил SKIP LOCKED до коммита первого. Сами запросы выполняет штатный сценарий.
type claimGate struct {
	worker.Queue

	tx       usecase.TxManager
	observed chan claimObservation
	release  <-chan struct{}
}

func (q claimGate) ClaimJobs(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	if q.release == nil {
		jobs, err := q.Queue.ClaimJobs(ctx, limit, lease)
		q.observed <- claimObservation{jobs: jobs, err: err}
		return jobs, err
	}
	var jobs []domain.Job
	err := q.tx.WithinTx(ctx, func(ctx context.Context) error {
		var err error
		jobs, err = q.Queue.ClaimJobs(ctx, limit, lease)
		q.observed <- claimObservation{jobs: jobs, err: err}
		if err != nil {
			return err
		}
		select {
		case <-q.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	return jobs, err
}

type shutdownBlockingSpeech struct {
	usecase.SpeechRecognizer

	started chan struct{}
}

func (s shutdownBlockingSpeech) Submit(ctx context.Context, _ domain.AudioRef) (usecase.SpeechOperation, error) {
	s.started <- struct{}{}
	<-ctx.Done()
	return usecase.SpeechOperation{}, ctx.Err()
}

func awaitClaim(t *testing.T, ch <-chan claimObservation) claimObservation {
	t.Helper()
	select {
	case got := <-ch:
		require.NoError(t, got.err)
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("worker claim did not finish while the other transaction held the row")
		return claimObservation{}
	}
}

func TestTwoWorkersClaimOneJobAndShutdown(t *testing.T) {
	f := newE2EFixture(t)
	ctx := t.Context()
	u, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "concurrent-claim")
	require.NoError(t, err)
	res, err := f.upload.UploadSample(ctx, u.ID, "standup.ogg", "")
	require.NoError(t, err)
	_, err = f.pool.Exec(ctx, `UPDATE jobs SET attempts = 2 WHERE meeting_id = $1`, res.ID)
	require.NoError(t, err)

	jobs := postgres.NewJobRepository(f.pool)
	tx := postgres.NewTxManager(f.pool)
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{})
	release := make(chan struct{})
	first, second := make(chan claimObservation, 1), make(chan claimObservation, 1)
	speech := shutdownBlockingSpeech{started: make(chan struct{}, 2)}
	process := usecase.NewProcessJob(jobs, postgres.NewResultRepository(f.pool), speech, nil, tx,
		time.Minute, time.Minute, usecase.WithProviderRetries(domain.RetryPolicy{}, nil))
	opts := worker.Options{Count: 1, PollInterval: time.Hour, Lease: time.Minute, StepTimeout: time.Minute}
	w1 := worker.New(claimGate{Queue: queue, tx: tx, observed: first, release: release}, process, opts)
	w2 := worker.New(claimGate{Queue: queue, observed: second}, process, opts)
	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { w1.Run(runCtx) })
	wg.Go(func() { w2.Run(runCtx) })
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	stop := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("workers did not stop")
		}
	}
	t.Cleanup(stop)
	w1.Wake()
	claimed := awaitClaim(t, first)
	require.Len(t, claimed.jobs, 1)
	require.Equal(t, res.ID, claimed.jobs[0].MeetingID)
	w2.Wake()
	require.Empty(t, awaitClaim(t, second).jobs, "locked job must not be claimed by the second worker")
	close(release)
	select {
	case <-speech.started:
	case <-time.After(5 * time.Second):
		t.Fatal("claimed job did not reach the provider")
	}
	w2.Wake()
	require.Empty(t, awaitClaim(t, second).jobs)
	stop()
	require.Empty(t, speech.started, "only one worker may invoke the provider")

	var status string
	var attempts, claims, returns int
	var claimID int64
	var unlocked bool
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT status, attempts, claim_id, locked_until IS NULL FROM jobs WHERE meeting_id = $1`,
		res.ID).Scan(&status, &attempts, &claimID, &unlocked))
	require.Equal(t, "created", status)
	require.Equal(t, 2, attempts)
	require.Equal(t, claimed.jobs[0].ClaimID, claimID)
	require.True(t, unlocked)
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE from_status = 'created' AND to_status = 'processing'),
		 count(*) FILTER (WHERE from_status = 'processing' AND to_status = 'created')
		 FROM job_status_history WHERE job_id = $1`, claimed.jobs[0].ID).Scan(&claims, &returns))
	require.Equal(t, 1, claims)
	require.Equal(t, 1, returns)
}
