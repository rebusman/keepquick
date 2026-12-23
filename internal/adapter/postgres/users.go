package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
)

// UserRepository разрешает владельца по паре платформа + внешний ID.
type UserRepository struct {
	pool *pgxpool.Pool
}

// NewUserRepository собирает репозиторий пользователей.
func NewUserRepository(pool *pgxpool.Pool) *UserRepository {
	return &UserRepository{pool: pool}
}

// GetOrCreate создаёт пользователя при первом обращении и возвращает существующего при конкурентном повторе.
func (r *UserRepository) GetOrCreate(
	ctx context.Context,
	platform domain.Platform,
	externalID string,
) (domain.User, error) {
	q := querierFrom(ctx, r.pool)
	u := domain.User{Platform: platform, ExternalID: externalID}
	err := q.QueryRow(ctx,
		`INSERT INTO users (platform, external_id) VALUES ($1, $2)
		 ON CONFLICT (platform, external_id) DO NOTHING
		 RETURNING id, created_at`, string(platform), externalID).Scan(&u.ID, &u.CreatedAt)
	if err == nil {
		return u, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.User{}, fmt.Errorf("postgres: create user: %w", err)
	}
	err = q.QueryRow(ctx,
		`SELECT id, created_at FROM users WHERE platform = $1 AND external_id = $2`,
		string(platform), externalID).Scan(&u.ID, &u.CreatedAt)
	if err != nil {
		return domain.User{}, fmt.Errorf("postgres: get user: %w", err)
	}
	return u, nil
}
