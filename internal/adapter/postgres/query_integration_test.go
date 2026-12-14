//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
)

func TestOwnerMeetingQueries(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	alice := insertUser(t, pool, "telegram", "read-alice")
	bob := insertUser(t, pool, "vk", "read-bob")
	older := insertMeeting(t, pool, alice, nil)
	newer := insertMeeting(t, pool, alice, nil)
	insertJob(t, pool, older)
	job := insertJob(t, pool, newer)
	insertHistory(t, pool, job)
	insertTranscript(t, pool, newer, "текст")

	_, err := pool.Exec(ctx, `UPDATE meetings SET created_at='2026-01-01' WHERE user_id=$1`, alice)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE jobs SET attempts=2,error_code='temporary',error_message='сеть',
  next_run_at='2026-01-03',updated_at='2026-01-04' WHERE id=$1`, job)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE job_status_history SET created_at='2026-01-02' WHERE job_id=$1`, job)
	require.NoError(t, err)

	results := postgres.NewResultRepository(pool)
	require.NoError(
		t,
		results.SaveSummary(
			ctx,
			newer,
			domain.Summary{Title: "Тема", Text: "Выжимка", Decisions: []string{"решение"}, Provider: "mock"},
		),
	)
	reads := postgres.NewMeetingReader(pool, time.Second)
	first, err := reads.ListByOwner(ctx, alice, 0, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, newer, first[0].ID)
	require.Equal(t, "Тема", first[0].Title)
	second, err := reads.ListByOwner(ctx, alice, 1, 1)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Equal(t, older, second[0].ID)
	empty, err := reads.ListByOwner(ctx, bob, 0, 1)
	require.NoError(t, err)
	require.Empty(t, empty)

	status, err := reads.ReadStatus(ctx, alice, newer)
	require.NoError(t, err)
	require.Equal(t, domain.StatusCreated, status.Status)
	require.Equal(t, 2, status.Attempts)
	require.Equal(t, "temporary", status.ErrorCode)
	require.Equal(t, 2, status.ChangedAt.UTC().Day())
	require.NotNil(t, status.NextAttempt)
	require.Equal(t, 3, status.NextAttempt.UTC().Day())

	content, err := reads.ReadContent(ctx, alice, newer)
	require.NoError(t, err)
	require.NotNil(t, content.Transcript)
	require.Equal(t, "текст", *content.Transcript)
	require.Equal(t, []string{"решение"}, content.Summary.Decisions)
	_, err = reads.ReadContent(ctx, bob, newer)
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = reads.ReadStatus(ctx, bob, newer)
	require.ErrorIs(t, err, domain.ErrNotFound)
}
