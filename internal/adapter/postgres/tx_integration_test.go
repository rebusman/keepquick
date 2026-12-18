//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
)

// Отменённый контекст вызова не должен мешать откату: транзакция закрывается
// в независимом ограниченном контексте, и соединение возвращается в пул.
func TestWithinTxRollbackAfterCancel(t *testing.T) {
	pool := startMigratedPool(t)
	tx := postgres.NewTxManager(pool)
	users := postgres.NewUserRepository(pool)

	ctx, cancel := context.WithCancel(t.Context())
	err := tx.WithinTx(ctx, func(ctx context.Context) error {
		if _, createErr := users.GetOrCreate(
			ctx,
			domain.PlatformTelegram,
			"tx-rollback-cancel-owner",
		); createErr != nil {
			return createErr
		}
		cancel()
		return context.Canceled
	})
	require.Error(t, err, "транзакция с отменённым контекстом должна завершиться ошибкой")

	var created int
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT count(*) FROM users WHERE external_id = $1`, "tx-rollback-cancel-owner").Scan(&created))
	require.Equal(t, 0, created, "запись отменённой транзакции не должна быть видна")

	stat := pool.Stat()
	require.Equal(t, int32(1), stat.TotalConns(), "соединение должно остаться в пуле после отката")
	require.Equal(t, int32(1), stat.IdleConns(), "соединение должно быть возвращено в пул: откат доведён до конца")
}
