//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/usecase"
)

func TestCommandResultPersistence(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	repo := postgres.NewProcessedEventRepository(pool)
	const owner = int64(77)

	first, err := repo.ClaimCommand(ctx, owner, "evt-command", time.Minute)
	require.NoError(t, err)
	require.True(t, first.Admitted)
	require.Nil(t, first.Reply)

	inFlight, err := repo.ClaimCommand(ctx, owner, "evt-command", time.Minute)
	require.NoError(t, err)
	require.False(t, inFlight.Admitted, "fresh claim must not run twice")
	require.Nil(t, inFlight.Reply)

	reply := usecase.CommandReply{
		Parts: []string{"первая часть", "вторая часть"},
		File:  &usecase.CommandFile{Name: "meeting.txt", Text: "материалы встречи"},
	}
	require.NoError(t, repo.CompleteCommand(ctx, owner, "evt-command", reply))
	stored, err := repo.ClaimCommand(ctx, owner, "evt-command", time.Minute)
	require.NoError(t, err)
	require.False(t, stored.Admitted)
	require.Equal(t, &reply, stored.Reply)

	_, err = repo.ClaimCommand(ctx, owner, "evt-stale", time.Minute)
	require.NoError(t, err)
	_, err = pool.Exec(ctx,
		`UPDATE processed_events SET claimed_at = now() - interval '2 minutes'
		 WHERE owner_id = $1 AND event_id = 'evt-stale'`, owner)
	require.NoError(t, err)
	reclaimed, err := repo.ClaimCommand(ctx, owner, "evt-stale", time.Minute)
	require.NoError(t, err)
	require.True(t, reclaimed.Admitted, "abandoned claim must be reclaimable after lease")
	require.Nil(t, reclaimed.Reply)

	_, err = pool.Exec(ctx,
		`UPDATE processed_events SET claimed_at = now() - interval '1 day'
		 WHERE owner_id = $1 AND event_id = 'evt-command'`, owner)
	require.NoError(t, err)
	completed, err := repo.ClaimCommand(ctx, owner, "evt-command", time.Millisecond)
	require.NoError(t, err)
	require.False(t, completed.Admitted, "completed command stays completed regardless of age")
	require.Equal(t, &reply, completed.Reply)

	otherOwner, err := repo.ClaimCommand(ctx, owner+1, "evt-command", time.Minute)
	require.NoError(t, err)
	require.True(t, otherOwner.Admitted, "event IDs are scoped by owner")

	n, err := repo.PurgeProcessedEvents(ctx, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
}
