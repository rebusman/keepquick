package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/usecase"
)

const rollbackTimeout = 5 * time.Second

type txKey struct{}

// querier — общий интерфейс pgx.Tx и pgxpool.Pool для запросов внутри или вне транзакции.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func querierFrom(ctx context.Context, pool *pgxpool.Pool) querier {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx
	}
	return pool
}

// TxManager выполняет fn в одной транзакции pgx, передавая её через context.
type TxManager struct {
	pool *pgxpool.Pool
}

// NewTxManager собирает менеджер транзакций на пуле соединений.
func NewTxManager(pool *pgxpool.Pool) *TxManager {
	return &TxManager{pool: pool}
}

// WithinTx сохраняет ошибку драйвера и выделяет неопределённый исход коммита.
func (m *TxManager) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: begin: %w", err)
	}
	defer m.rollback(ctx, tx)
	ctx = context.WithValue(ctx, txKey{}, tx)
	if err = fn(ctx); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
			return fmt.Errorf("postgres: commit not applied: %w", err)
		}
		return fmt.Errorf("%w: %w", usecase.ErrCommitUncertain, err)
	}
	return nil
}

func (m *TxManager) rollback(parent context.Context, tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), rollbackTimeout)
	defer cancel()
	_ = tx.Rollback(ctx)
}
