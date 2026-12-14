package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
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
	if err == nil {
		meeting.ID = id
		meeting.UserID = owner
		meeting.CreatedAt = createdAt
		return meeting, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.Meeting{}, fmt.Errorf("postgres: create meeting: %w", err)
	}
	if eventID == nil {
		return domain.Meeting{}, errors.New("postgres: unexpected conflict for independent upload")
	}
	existingID, err := r.FindIDByEvent(ctx, owner, meeting.SourceEventID)
	if err != nil {
		return domain.Meeting{}, fmt.Errorf("postgres: get duplicate meeting: %w", err)
	}
	return domain.Meeting{}, &domain.DuplicateEventError{MeetingID: existingID}
}

// FindIDByEvent ищет ранее принятую доставку у указанного владельца.
func (r *MeetingRepository) FindIDByEvent(ctx context.Context, owner int64, eventID string) (int64, error) {
	var id int64
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT id FROM meetings WHERE user_id = $1 AND source_event_id = $2`, owner, eventID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, domain.ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: find meeting by event: %w", err)
	}
	return id, nil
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
