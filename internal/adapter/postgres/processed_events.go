package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// ProcessedEventRepository очищает реестр обработанных событий по сроку и хранит ответы команд.
type ProcessedEventRepository struct {
	pool *pgxpool.Pool
}

var (
	_ usecase.ProcessedEventPurger = (*ProcessedEventRepository)(nil)
	_ usecase.CommandEvents        = (*ProcessedEventRepository)(nil)
)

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

// ClaimCommand резервирует событие команды на lease или возвращает сохранённый ответ;
// устаревшее незавершённое резервирование можно захватить повторно. ClaimedAt — версия
// резервирования: перезахват строго увеличивает её и отсекает запоздавшее сохранение.
func (r *ProcessedEventRepository) ClaimCommand(
	ctx context.Context,
	owner int64,
	eventID string,
	lease time.Duration,
) (usecase.CommandClaim, error) {
	var admitted bool
	var claimedAt *time.Time
	var responseJSON *string
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
        WITH claimed AS (
            INSERT INTO processed_events (owner_id, event_id, claimed_at)
            VALUES ($1, $2, now())
            ON CONFLICT (owner_id, event_id) DO UPDATE
            SET claimed_at = now()
            WHERE processed_events.meeting_id IS NULL
              AND processed_events.response IS NULL
              AND processed_events.claimed_at <= now() - ($3 * interval '1 microsecond')
            RETURNING claimed_at
        )
        SELECT EXISTS (SELECT 1 FROM claimed),
               (SELECT claimed_at FROM claimed),
               (SELECT response::text FROM processed_events
                WHERE owner_id = $1 AND event_id = $2 AND meeting_id IS NULL)`,
		owner, eventID, lease.Microseconds()).Scan(&admitted, &claimedAt, &responseJSON)
	if err != nil {
		return usecase.CommandClaim{}, fmt.Errorf("postgres: claim command: %w", err)
	}
	claim := usecase.CommandClaim{Admitted: admitted}
	if claimedAt != nil {
		claim.ClaimedAt = *claimedAt
	}
	if responseJSON == nil {
		return claim, nil
	}
	var reply usecase.CommandReply
	if unmarshalErr := json.Unmarshal([]byte(*responseJSON), &reply); unmarshalErr != nil {
		return usecase.CommandClaim{}, fmt.Errorf("postgres: decode command reply: %w", unmarshalErr)
	}
	claim.Reply = &reply
	return claim, nil
}

// CompleteCommand сохраняет ответ выполненной команды вместе с event_id.
// Ответ записывается только для текущего резервирования: устаревший claimedAt,
// уже сохранённый ответ или удалённая запись дают 0 строк → domain.ErrLeaseLost.
func (r *ProcessedEventRepository) CompleteCommand(
	ctx context.Context,
	owner int64,
	eventID string,
	claimedAt time.Time,
	reply usecase.CommandReply,
) error {
	raw, err := json.Marshal(reply)
	if err != nil {
		return fmt.Errorf("postgres: encode command reply: %w", err)
	}
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
        UPDATE processed_events
        SET response = $3::jsonb
        WHERE owner_id = $1 AND event_id = $2 AND meeting_id IS NULL
          AND response IS NULL AND claimed_at = $4`,
		owner, eventID, string(raw), claimedAt)
	if err != nil {
		return fmt.Errorf("postgres: complete command: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}
