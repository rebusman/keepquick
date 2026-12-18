package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/usecase"
)

// ProcessedEventRepository очищает реестр обработанных событий по сроку.
type ProcessedEventRepository struct {
	pool *pgxpool.Pool
}

var _ usecase.ProcessedEventPurger = (*ProcessedEventRepository)(nil)

// NewProcessedEventRepository собирает репозиторий реестра обработанных событий.
func NewProcessedEventRepository(pool *pgxpool.Pool) *ProcessedEventRepository {
	return &ProcessedEventRepository{pool: pool}
}

// PurgeProcessedEvents удаляет записи, созданные раньше указанного момента.
func (r *ProcessedEventRepository) PurgeProcessedEvents(ctx context.Context, before time.Time) (int64, error) {
	var count int64
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
        WITH expired AS (
            DELETE FROM processed_events WHERE created_at < $1
            RETURNING owner_id, event_id, meeting_id
        ), released AS (
            UPDATE meetings m SET source_event_id = NULL
            FROM expired e
            WHERE m.id = e.meeting_id AND m.user_id = e.owner_id AND m.source_event_id = e.event_id
        )
        SELECT count(*) FROM expired`, before).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("postgres: purge processed events: %w", err)
	}
	return count, nil
}

// ClaimCommand резервирует событие до выполнения команды, в том числе между экземплярами бота.
func (r *ProcessedEventRepository) ClaimCommand(ctx context.Context, owner int64, eventID string) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
        INSERT INTO processed_events (owner_id, event_id) VALUES ($1, $2)
        ON CONFLICT (owner_id, event_id) DO NOTHING`, owner, eventID)
	if err != nil {
		return false, fmt.Errorf("postgres: claim command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
