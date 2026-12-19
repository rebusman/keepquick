package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// MeetingRepository создаёт встречи владельца и проверяет их существование.
type MeetingRepository struct {
	pool *pgxpool.Pool
}

// NewMeetingRepository собирает репозиторий встреч.
func NewMeetingRepository(pool *pgxpool.Pool) *MeetingRepository {
	return &MeetingRepository{pool: pool}
}

// Create вставляет встречу; при конфликте пары владелец + событие возвращает DuplicateEventError с ID победителя.
func (r *MeetingRepository) Create(ctx context.Context, owner int64, meeting domain.Meeting) (domain.Meeting, error) {
	q := querierFrom(ctx, r.pool)
	var eventID any
	if meeting.SourceEventID != "" {
		eventID = meeting.SourceEventID
	}
	var id int64
	var createdAt time.Time
	err := q.QueryRow(ctx,
		`INSERT INTO meetings (user_id, file_key, source_name, mime, size_bytes, source_event_id)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (user_id, source_event_id) DO NOTHING
		 RETURNING id, created_at`,
		owner, meeting.FileKey, meeting.SourceName, meeting.MIME, meeting.SizeBytes, eventID).Scan(&id, &createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		if eventID == nil {
			return domain.Meeting{}, errors.New("postgres: unexpected conflict for independent upload")
		}
		return domain.Meeting{}, r.duplicate(ctx, owner, meeting.SourceEventID)
	}
	if err != nil {
		return domain.Meeting{}, fmt.Errorf("postgres: create meeting: %w", err)
	}
	if eventID != nil {
		tag, regErr := q.Exec(ctx,
			`INSERT INTO processed_events (owner_id, event_id, meeting_id) VALUES ($1, $2, $3)
			 ON CONFLICT (owner_id, event_id) DO NOTHING`,
			owner, meeting.SourceEventID, id)
		if regErr != nil {
			return domain.Meeting{}, fmt.Errorf("postgres: register processed event: %w", regErr)
		}
		if tag.RowsAffected() == 0 {
			return domain.Meeting{}, r.duplicate(ctx, owner, meeting.SourceEventID)
		}
	}
	meeting.ID = id
	meeting.UserID = owner
	meeting.CreatedAt = createdAt
	return meeting, nil
}

// duplicate находит ранее принятую встречу владельца по событию и возвращает DuplicateEventError с её ID.
func (r *MeetingRepository) duplicate(ctx context.Context, owner int64, eventID string) error {
	var id int64
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT COALESCE(
		     (SELECT meeting_id FROM processed_events WHERE owner_id = $1 AND event_id = $2),
		     (SELECT id FROM meetings WHERE user_id = $1 AND source_event_id = $2))`,
		owner, eventID).Scan(&id)
	if err != nil {
		return fmt.Errorf("postgres: get duplicate meeting: %w", err)
	}
	return &domain.DuplicateEventError{MeetingID: id}
}

// FindEvent ищет результат обработки события по владельцу и идентификатору события.
func (r *MeetingRepository) FindEvent(
	ctx context.Context,
	owner int64,
	eventID string,
) (usecase.ProcessedEvent, error) {
	var event usecase.ProcessedEvent
	var status *string
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT e.meeting_id, m.id IS NULL, j.status::text
		 FROM processed_events e
		 LEFT JOIN meetings m ON m.id = e.meeting_id AND m.user_id = e.owner_id
		 LEFT JOIN jobs j ON j.meeting_id = m.id
		 WHERE e.owner_id = $1 AND e.event_id = $2 AND e.meeting_id IS NOT NULL`, owner, eventID).Scan(&event.MeetingID, &event.Deleted, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return usecase.ProcessedEvent{}, domain.ErrNotFound
	}
	if err != nil {
		return usecase.ProcessedEvent{}, fmt.Errorf("postgres: find processed event: %w", err)
	}
	if status != nil {
		event.Status = domain.JobStatus(*status)
	}
	return event, nil
}

// Delete удаляет встречу владельца и ставит задание очистки файла одной SQL-командой.
func (r *MeetingRepository) Delete(ctx context.Context, owner int64, id int64) error {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx,
		`WITH del AS (
		     DELETE FROM meetings WHERE id = $1 AND user_id = $2
		     RETURNING id, file_key
		 )
		 INSERT INTO file_cleanup_jobs (meeting_id, file_key)
		 SELECT id, file_key FROM del`,
		id, owner)
	if err != nil {
		return fmt.Errorf("postgres: delete meeting: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// Exists сообщает, есть ли у владельца встреча с этим ID.
func (r *MeetingRepository) Exists(ctx context.Context, owner int64, id int64) (bool, error) {
	q := querierFrom(ctx, r.pool)
	var exists bool
	err := q.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM meetings WHERE id = $1 AND user_id = $2)`, id, owner).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("postgres: meeting exists: %w", err)
	}
	return exists, nil
}
