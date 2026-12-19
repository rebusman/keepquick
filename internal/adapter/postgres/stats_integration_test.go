//go:build integration

package postgres_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
)

func TestQueueStats(t *testing.T) {
	pool := startMigratedPool(t)
	repo := postgres.NewJobRepository(pool)
	stats, err := repo.Stats(t.Context())
	require.NoError(t, err)
	require.Empty(t, stats.ByStatus)
	require.Zero(t, stats.OldestUnfinishedAge)
	owner := insertUser(t, pool, "telegram", "stats-owner")
	statuses := []domain.JobStatus{domain.StatusCreated, domain.StatusProcessing, domain.StatusTranscribed,
		domain.StatusSummarized, domain.StatusCompleted, domain.StatusFailed}
	for _, status := range statuses {
		id := insertJob(t, pool, insertMeeting(t, pool, owner, nil))
		_, err = pool.Exec(t.Context(), `UPDATE jobs SET status=$2,
		locked_until=CASE WHEN $2::job_status IN ('processing','transcribed','summarized') THEN now()+interval '1 minute' END,
		created_at=statement_timestamp()-interval '1 minute' WHERE id=$1`, id, string(status))
		require.NoError(t, err)
	}
	stats, err = repo.Stats(t.Context())
	require.NoError(t, err)
	for _, status := range statuses {
		require.Equal(t, int64(1), stats.ByStatus[status])
	}
	require.GreaterOrEqual(t, stats.OldestUnfinishedAge, time.Minute)
	require.Less(t, stats.OldestUnfinishedAge, 2*time.Minute)
	_, err = pool.Exec(t.Context(), `UPDATE jobs SET status='completed', locked_until=NULL`)
	require.NoError(t, err)
	stats, err = repo.Stats(t.Context())
	require.NoError(t, err)
	require.Zero(t, stats.OldestUnfinishedAge)
}

func TestQueueStatsPlan(t *testing.T) {
	pool := startMigratedPool(t)
	owner := insertUser(t, pool, "telegram", "stats-plan")
	_, err := pool.Exec(t.Context(), `WITH added AS (
		INSERT INTO meetings(user_id, source_name, file_key, mime, size_bytes)
		SELECT $1, 'stats.wav', 'stats-' || n, 'audio/wav', 1 FROM generate_series(1,20000) n RETURNING id
	) INSERT INTO jobs(meeting_id) SELECT id FROM added`, owner)
	require.NoError(t, err)
	rows, err := pool.Query(t.Context(), `EXPLAIN (ANALYZE, BUFFERS) SELECT status, count(*),
		COALESCE(GREATEST(0, EXTRACT(EPOCH FROM (statement_timestamp() -
		min(min(created_at)) FILTER (WHERE status NOT IN ('completed','failed')) OVER ()))), 0)::float8
		FROM jobs GROUP BY status`)
	require.NoError(t, err)
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan = append(plan, line)
	}
	require.NoError(t, rows.Err())
	t.Log(strings.Join(plan, "\n"))
}
