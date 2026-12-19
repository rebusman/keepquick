package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// MeetingReader читает принадлежащие пользователю встречи.
type MeetingReader struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

// NewMeetingReader собирает репозиторий пользовательских запросов.
func NewMeetingReader(pool *pgxpool.Pool, timeout time.Duration) *MeetingReader {
	return &MeetingReader{pool: pool, timeout: timeout}
}

// CountByOwner считает встречи владельца для навигации с пустой страницы.
func (r *MeetingReader) CountByOwner(ctx context.Context, owner int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var count int64
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT count(*) FROM meetings m JOIN jobs j ON j.meeting_id=m.id WHERE m.user_id=$1`, owner).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("postgres: count meetings: %w", err)
	}
	return count, nil
}

// ListByOwner возвращает записи выбранного владельца по убыванию даты и ID.
func (r *MeetingReader) ListByOwner(
	ctx context.Context,
	owner, offset int64,
	limit int,
) ([]usecase.MeetingView, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	rows, err := querierFrom(ctx, r.pool).Query(ctx,
		`SELECT m.id, m.created_at, COALESCE(NULLIF(m.title, ''), NULLIF(s.title, ''), left(s.text, 120), ''), j.status
    FROM meetings m JOIN jobs j ON j.meeting_id=m.id
    LEFT JOIN summaries s ON s.meeting_id=m.id
    WHERE m.user_id=$1 ORDER BY m.created_at DESC, m.id DESC LIMIT $2 OFFSET $3`, owner, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("postgres: list meetings: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (usecase.MeetingView, error) {
		var item usecase.MeetingView
		if scanErr := row.Scan(&item.ID, &item.CreatedAt, &item.Title, &item.Status); scanErr != nil {
			return usecase.MeetingView{}, fmt.Errorf("scan meeting: %w", scanErr)
		}
		return item, nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: read meetings: %w", err)
	}
	return items, nil
}

// ReadStatus читает актуальное состояние и время последнего перехода.
func (r *MeetingReader) ReadStatus(ctx context.Context, owner, id int64) (usecase.StatusView, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var status usecase.StatusView
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT m.id, j.status, m.created_at,
      COALESCE((SELECT h.created_at FROM job_status_history h WHERE h.job_id=j.id
                ORDER BY h.created_at DESC LIMIT 1), j.created_at),
      j.attempts, COALESCE(j.error_code,''),
      CASE WHEN j.status='created' AND j.attempts>0 AND j.error_code IS NOT NULL THEN j.next_run_at END
    FROM meetings m JOIN jobs j ON j.meeting_id=m.id
    WHERE m.user_id=$1 AND m.id=$2`, owner, id).
		Scan(&status.ID, &status.Status, &status.CreatedAt, &status.ChangedAt, &status.Attempts,
			&status.ErrorCode, &status.NextAttempt)
	return status, readMeetingError(err)
}

// ReadContent читает транскрипцию и выжимку одним запросом с проверкой владельца.
func (r *MeetingReader) ReadContent(ctx context.Context, owner, id int64) (usecase.MeetingContent, error) {
	return r.readContent(ctx, owner, id, "")
}

// ReadChatContent подбирает фрагменты транскрипции по словам вопроса.
func (r *MeetingReader) ReadChatContent(
	ctx context.Context, owner, id int64, question string,
) (usecase.MeetingContent, error) {
	return r.readContent(ctx, owner, id, question)
}

func (r *MeetingReader) readContent(
	ctx context.Context, owner, id int64, question string,
) (usecase.MeetingContent, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var content usecase.MeetingContent
	var title, text *string
	var data []byte
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT j.status,
      CASE WHEN t.tsv @@ q THEN
        ts_headline('russian', t.text, q, 'MaxFragments=2, MaxWords=25, MinWords=8, StartSel="", StopSel=""')
      ELSE t.text END,
      s.title,s.text,s.details
    FROM meetings m JOIN jobs j ON j.meeting_id=m.id
    LEFT JOIN transcripts t ON t.meeting_id=m.id LEFT JOIN summaries s ON s.meeting_id=m.id
    CROSS JOIN websearch_to_tsquery('russian',
      regexp_replace(trim(regexp_replace($3, '[^[:alnum:]]+', ' ', 'g')), ' +', ' OR ', 'g')) AS q
    WHERE m.user_id=$1 AND m.id=$2`, owner, id, question).
		Scan(&content.Status, &content.Transcript, &title, &text, &data)
	if err != nil {
		return usecase.MeetingContent{}, readMeetingError(err)
	}
	if text != nil {
		var details summaryDetails
		if decodeErr := json.Unmarshal(data, &details); decodeErr != nil {
			return usecase.MeetingContent{}, fmt.Errorf("postgres: decode summary details: %w", decodeErr)
		}
		content.Summary = &domain.Summary{
			Title: deref(title), Text: *text, KeyPoints: details.KeyPoints,
			Decisions: details.Decisions, ActionItems: details.ActionItems,
		}
	}
	return content, nil
}

func readMeetingError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: read meeting: %w", err)
	}
	return nil
}

var _ usecase.MeetingReader = (*MeetingReader)(nil)
var _ usecase.MeetingContentReader = (*MeetingReader)(nil)
