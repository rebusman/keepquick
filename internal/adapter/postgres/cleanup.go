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

// CleanupRepository — служебная очередь очистки файлов.
type CleanupRepository struct {
	pool *pgxpool.Pool
}

var _ usecase.CleanupQueue = (*CleanupRepository)(nil)

// NewCleanupRepository собирает репозиторий очереди очистки.
func NewCleanupRepository(pool *pgxpool.Pool) *CleanupRepository {
	return &CleanupRepository{pool: pool}
}

// Claim захватывает одно готовое задание: claim_id + 1 и аренда (FOR UPDATE SKIP LOCKED).
func (r *CleanupRepository) Claim(ctx context.Context, lease time.Duration) (domain.CleanupJob, bool, error) {
	var job domain.CleanupJob
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`WITH picked AS (
		     SELECT id FROM file_cleanup_jobs
		     WHERE next_run_at <= clock_timestamp()
		       AND (locked_until IS NULL OR locked_until <= clock_timestamp())
		     ORDER BY next_run_at
		     LIMIT 1
		     FOR UPDATE SKIP LOCKED
		 ), upd AS (
		     UPDATE file_cleanup_jobs j
		     SET claim_id = j.claim_id + 1,
		         locked_until = clock_timestamp() + make_interval(secs => $1)
		     FROM picked WHERE j.id = picked.id
		     RETURNING j.id, j.meeting_id, j.file_key, j.claim_id
		 )
		 SELECT id, meeting_id, file_key, claim_id FROM upd`,
		lease.Seconds()).Scan(&job.ID, &job.MeetingID, &job.FileKey, &job.ClaimID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CleanupJob{}, false, nil
	}
	if err != nil {
		return domain.CleanupJob{}, false, fmt.Errorf("postgres: claim cleanup job: %w", err)
	}
	return job, true, nil
}

// Complete удаляет задание текущего захвата; устаревший claim_id или истёкшая аренда → domain.ErrLeaseLost.
func (r *CleanupRepository) Complete(ctx context.Context, id int64, claimID int64) error {
	q := querierFrom(ctx, r.pool)
	if err := lockCleanupJob(ctx, q, id); err != nil {
		return err
	}
	tag, err := q.Exec(ctx,
		`DELETE FROM file_cleanup_jobs
		 WHERE id = $1 AND claim_id = $2 AND locked_until > clock_timestamp()`,
		id, claimID)
	if err != nil {
		return fmt.Errorf("postgres: complete cleanup job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// Postpone переносит срок и снимает аренду текущего захвата; устаревший захват → domain.ErrLeaseLost.
func (r *CleanupRepository) Postpone(ctx context.Context, id int64, claimID int64, nextRunAt time.Time) error {
	q := querierFrom(ctx, r.pool)
	if err := lockCleanupJob(ctx, q, id); err != nil {
		return err
	}
	tag, err := q.Exec(ctx,
		`UPDATE file_cleanup_jobs
		 SET next_run_at = $3, locked_until = NULL
		 WHERE id = $1 AND claim_id = $2 AND locked_until > clock_timestamp()`,
		id, claimID, nextRunAt)
	if err != nil {
		return fmt.Errorf("postgres: postpone cleanup job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// lockCleanupJob берёт строку задания под блокировку в текущей транзакции; отсутствие строки → ErrLeaseLost.
func lockCleanupJob(ctx context.Context, q querier, id int64) error {
	var lockedID int64
	err := q.QueryRow(ctx, `SELECT id FROM file_cleanup_jobs WHERE id = $1 FOR UPDATE`, id).Scan(&lockedID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("postgres: lock cleanup job: %w", err)
	}
	return nil
}
