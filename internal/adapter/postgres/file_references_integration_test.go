//go:build integration

package postgres_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
)

func TestReferencedKeysFindsMeetingsAndCleanupJobs(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	user := insertUser(t, pool, "telegram", "refs-user")
	_, err := pool.Exec(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'live-key', 'audio/ogg', 0)`, user)
	require.NoError(t, err)
	insertCleanupJob(t, pool, 1, "queued-key")
	repo := postgres.NewFileReferenceRepository(pool)

	found, err := repo.ReferencedKeys(ctx, []string{"live-key", "queued-key", "orphan-key"})

	require.NoError(t, err)
	require.ElementsMatch(t, []string{"live-key", "queued-key"}, found)

	none, err := repo.ReferencedKeys(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, none)
}
