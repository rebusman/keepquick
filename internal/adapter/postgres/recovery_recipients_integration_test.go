//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// releaseInTx вызывает системную команду восстановления внутри транзакции, как RecoverJobs.
func releaseInTx(
	ctx context.Context,
	tx *postgres.TxManager,
	jobs *postgres.JobRepository,
	policy domain.RecoveryPolicy,
) (usecase.Released, error) {
	var released usecase.Released
	err := tx.WithinTx(ctx, func(ctx context.Context) error {
		r, releaseErr := jobs.ReleaseExpired(ctx, policy)
		if releaseErr != nil {
			return releaseErr
		}
		released = r
		return nil
	})
	return released, err
}

func TestReleaseExpiredRecipients(t *testing.T) {
	pool := startMigratedPool(t)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)

	t.Run("failed recipient and code", func(t *testing.T) {
		owner := insertUser(t, pool, "telegram", "recipients-failed")
		meetingID := insertMeeting(t, pool, owner, nil)
		id := insertActiveJob(t, pool, meetingID, domain.StatusProcessing, -time.Minute)
		_, err := pool.Exec(t.Context(), `UPDATE jobs SET recovery_returns = 1 WHERE id = $1`, id)
		require.NoError(t, err)

		released, err := releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 1})
		require.NoError(t, err)
		require.Zero(t, released.Returned)
		require.Len(t, released.Failed, 1)
		f := released.Failed[0]
		require.Equal(t, meetingID, f.MeetingID)
		require.Equal(t, owner, f.Owner.ID)
		require.Equal(t, domain.PlatformTelegram, f.Owner.Platform)
		require.Equal(t, "recipients-failed", f.Owner.ExternalID)
		require.Equal(t, domain.RecoveryLimitExceeded, f.Reason)
		status, _ := jobState(t, pool, id)
		require.Equal(t, "failed", status)
		require.True(t, domain.CanTransition(domain.StatusProcessing, domain.StatusFailed))
	})

	t.Run("mixed pass created and failed", func(t *testing.T) {
		owner := insertUser(t, pool, "vk", "recipients-mixed")
		returnedMeeting := insertMeeting(t, pool, owner, nil)
		failedMeeting := insertMeeting(t, pool, owner, nil)
		returnedID := insertActiveJob(t, pool, returnedMeeting, domain.StatusTranscribed, -time.Minute)
		failedID := insertActiveJob(t, pool, failedMeeting, domain.StatusSummarized, -time.Minute)
		_, err := pool.Exec(t.Context(), `UPDATE jobs SET recovery_returns = 2 WHERE id = $1`, failedID)
		require.NoError(t, err)

		released, err := releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 2})
		require.NoError(t, err)
		require.Equal(t, 1, released.Returned)
		require.Len(t, released.Failed, 1)
		require.Equal(t, failedMeeting, released.Failed[0].MeetingID)
		require.Equal(t, domain.PlatformVK, released.Failed[0].Owner.Platform)
		require.Equal(t, "recipients-mixed", released.Failed[0].Owner.ExternalID)
		status, _ := jobState(t, pool, returnedID)
		require.Equal(t, "created", status)
		status, _ = jobState(t, pool, failedID)
		require.Equal(t, "failed", status)
	})

	t.Run("second pass over already failed", func(t *testing.T) {
		owner := insertUser(t, pool, "telegram", "recipients-second-pass")
		id := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, -time.Minute)
		_, err := pool.Exec(t.Context(), `UPDATE jobs SET recovery_returns = 1 WHERE id = $1`, id)
		require.NoError(t, err)

		released, err := releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 1})
		require.NoError(t, err)
		require.Len(t, released.Failed, 1)

		released, err = releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 1})
		require.NoError(t, err)
		require.Zero(t, released.Returned)
		require.Empty(t, released.Failed, "already failed job must not be reported again")
		require.Equal(t, 1, historyCount(t, pool, id, ""))
	})

	t.Run("concurrent recovery reports failed once", func(t *testing.T) {
		owner := insertUser(t, pool, "telegram", "recipients-concurrent")
		id := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusProcessing, -time.Minute)
		_, err := pool.Exec(t.Context(), `UPDATE jobs SET recovery_returns = 1 WHERE id = $1`, id)
		require.NoError(t, err)

		ctx := t.Context()
		var wg sync.WaitGroup
		start := make(chan struct{})
		results := make(chan usecase.Released, 2)
		errs := make(chan error, 2)
		for range 2 {
			wg.Go(func() {
				<-start
				released, releaseErr := releaseInTx(ctx, tx, jobs, domain.RecoveryPolicy{MaxReturns: 1})
				results <- released
				errs <- releaseErr
			})
		}
		close(start)
		wg.Wait()
		totalFailed := 0
		for range 2 {
			require.NoError(t, <-errs)
			totalFailed += len((<-results).Failed)
		}
		require.Equal(t, 1, totalFailed, "exactly one pass may report the failed job")
		status, locked := jobState(t, pool, id)
		require.Equal(t, "failed", status)
		require.Nil(t, locked)
		require.Equal(t, 1, historyCount(t, pool, id, ""))
	})

	t.Run("rollback reports nothing", func(t *testing.T) {
		owner := insertUser(t, pool, "telegram", "recipients-rollback")
		id := insertActiveJob(t, pool, insertMeeting(t, pool, owner, nil), domain.StatusSummarized, -time.Minute)
		_, err := pool.Exec(t.Context(), `UPDATE jobs SET recovery_returns = 2 WHERE id = $1`, id)
		require.NoError(t, err)
		_, err = pool.Exec(t.Context(), `CREATE FUNCTION fail_recipient_history() RETURNS trigger AS $$
		 BEGIN RAISE EXCEPTION 'forced recipient history failure'; END; $$ LANGUAGE plpgsql`)
		require.NoError(t, err)
		_, err = pool.Exec(t.Context(), `CREATE TRIGGER fail_recipient_history_trg BEFORE INSERT ON job_status_history
		 FOR EACH ROW WHEN (NEW.to_status = 'failed') EXECUTE FUNCTION fail_recipient_history()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, _ = pool.Exec(context.Background(),
				`DROP TRIGGER IF EXISTS fail_recipient_history_trg ON job_status_history`)
			_, _ = pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS fail_recipient_history`)
		})

		released, err := releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 2})
		require.Error(t, err)
		require.Zero(t, released.Returned)
		require.Empty(t, released.Failed)
		status, locked := jobState(t, pool, id)
		require.Equal(t, "summarized", status)
		require.NotNil(t, locked)
		require.Zero(t, historyCount(t, pool, id, ""))

		_, err = pool.Exec(t.Context(), `DROP TRIGGER fail_recipient_history_trg ON job_status_history`)
		require.NoError(t, err)
		released, err = releaseInTx(t.Context(), tx, jobs, domain.RecoveryPolicy{MaxReturns: 2})
		require.NoError(t, err)
		require.Len(t, released.Failed, 1)
		require.Equal(t, domain.RecoveryLimitExceeded, released.Failed[0].Reason)
	})
}
