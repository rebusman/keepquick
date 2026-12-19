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

// JobRepository создаёт задачу встречи с начальной записью истории.
type JobRepository struct {
	pool *pgxpool.Pool
}

// NewJobRepository собирает репозиторий задач.
func NewJobRepository(pool *pgxpool.Pool) *JobRepository {
	return &JobRepository{pool: pool}
}

// Create вставляет задачу и историю NULL → created одной SQL-командой в текущей транзакции.
func (r *JobRepository) Create(ctx context.Context, owner int64, meetingID int64) (domain.Job, error) {
	q := querierFrom(ctx, r.pool)
	var j domain.Job
	var status string
	err := q.QueryRow(ctx,
		`WITH new_job AS (
		     INSERT INTO jobs (meeting_id)
		     SELECT $1 WHERE EXISTS (SELECT 1 FROM meetings WHERE id = $1 AND user_id = $2)
		     RETURNING id, meeting_id, status, claim_id, attempts
		 ), hist AS (
		     INSERT INTO job_status_history (job_id, from_status, to_status)
		     SELECT id, NULL, status FROM new_job
		 )
		 SELECT id, meeting_id, status, claim_id, attempts FROM new_job`,
		meetingID, owner).Scan(&j.ID, &j.MeetingID, &status, &j.ClaimID, &j.Attempts)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Job{}, domain.ErrNotFound
		}
		return domain.Job{}, fmt.Errorf("postgres: create job: %w", err)
	}
	j.Status = domain.JobStatus(status)
	return j, nil
}

// Requeue возвращает задачу владельца из failed в created со сбросом attempts и очисткой ошибки.
func (r *JobRepository) Requeue(ctx context.Context, owner int64, id int64) (domain.JobStatus, error) {
	q := querierFrom(ctx, r.pool)
	var status string
	err := q.QueryRow(ctx,
		`SELECT j.status FROM jobs j JOIN meetings m ON m.id = j.meeting_id
		 WHERE m.user_id = $1 AND m.id = $2
		 FOR UPDATE OF j`, owner, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("postgres: lock job for requeue: %w", err)
	}
	current := domain.JobStatus(status)
	if current != domain.StatusFailed {
		return current, fmt.Errorf("%w: requeue from %s", domain.ErrInvalidTransition, current)
	}
	tag, err := q.Exec(ctx,
		`WITH upd AS (
		     UPDATE jobs j
		     SET status = 'created', attempts = 0, recovery_returns = 0, error_code = NULL, error_message = NULL,
		         speech_operation_id = NULL, speech_deadline_at = NULL,
		         next_run_at = now(), locked_until = NULL, updated_at = now()
		     FROM meetings m
		     WHERE j.meeting_id = m.id AND m.user_id = $1 AND m.id = $2 AND j.status = 'failed'
		     RETURNING j.id
		 )
		 INSERT INTO job_status_history (job_id, from_status, to_status)
		 SELECT id, 'failed', 'created' FROM upd`,
		owner, id)
	if err != nil {
		return current, fmt.Errorf("postgres: requeue job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return current, errors.New("postgres: requeue affected no rows under lock")
	}
	return domain.StatusCreated, nil
}

// Claim захватывает готовые задачи: created → processing с монотонным claim_id и историей.
func (r *JobRepository) Claim(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx,
		`WITH picked AS (
		     SELECT id FROM jobs
		     WHERE status = 'created' AND next_run_at <= clock_timestamp()
		     ORDER BY next_run_at
		     LIMIT $1
		     FOR UPDATE SKIP LOCKED
		 ), upd AS (
		     UPDATE jobs j
		     SET status = 'processing', claim_id = j.claim_id + 1,
		         locked_until = clock_timestamp() + make_interval(secs => $2), updated_at = now()
		     FROM picked WHERE j.id = picked.id
		     RETURNING j.id, j.meeting_id, j.status, j.claim_id, j.attempts,
		               j.speech_operation_id, j.speech_deadline_at
		 ), hist AS (
		     INSERT INTO job_status_history (job_id, from_status, to_status)
		     SELECT id, 'created', 'processing' FROM upd
		 )
		 SELECT id, meeting_id, status, claim_id, attempts, speech_operation_id, speech_deadline_at FROM upd`,
		limit, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("postgres: claim jobs: %w", err)
	}
	defer rows.Close()
	var jobs []domain.Job
	for rows.Next() {
		var j domain.Job
		var status string
		var operationID *string
		var deadline *time.Time
		if err = rows.Scan(&j.ID, &j.MeetingID, &status, &j.ClaimID, &j.Attempts, &operationID, &deadline); err != nil {
			return nil, fmt.Errorf("postgres: scan claimed job: %w", err)
		}
		j.Status = domain.JobStatus(status)
		if operationID != nil && deadline != nil {
			j.SpeechOperationID = *operationID
			j.SpeechDeadlineAt = *deadline
		}
		jobs = append(jobs, j)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: claim rows: %w", err)
	}
	return jobs, nil
}

// Extend продлевает аренду текущего захвата; устаревший claim_id или истёкшая аренда → domain.ErrLeaseLost.
func (r *JobRepository) Extend(ctx context.Context, id int64, claimID int64, lease time.Duration) error {
	q := querierFrom(ctx, r.pool)
	if err := lockJob(ctx, q, id); err != nil {
		return err
	}
	tag, err := q.Exec(ctx,
		`UPDATE jobs
		 SET locked_until = clock_timestamp() + make_interval(secs => $3), updated_at = now()
		 WHERE id = $1 AND claim_id = $2
		   AND status IN ('processing', 'transcribed', 'summarized')
		   AND locked_until > clock_timestamp()`,
		id, claimID, lease.Seconds())
	if err != nil {
		return fmt.Errorf("postgres: extend lease: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// Transition меняет статус с точным from, пишет историю и применяет TransitionOpts.
func (r *JobRepository) Transition(
	ctx context.Context,
	id int64,
	claimID int64,
	from, to domain.JobStatus,
	opts usecase.TransitionOpts,
) error {
	if !domain.CanTransition(from, to) {
		return fmt.Errorf("%w: %s → %s", domain.ErrInvalidTransition, from, to)
	}
	q := querierFrom(ctx, r.pool)
	if err := lockJob(ctx, q, id); err != nil {
		return err
	}
	active := to == domain.StatusProcessing || to == domain.StatusTranscribed || to == domain.StatusSummarized
	tag, err := q.Exec(ctx,
		`WITH upd AS (
		     UPDATE jobs
		     SET status = $4,
		         attempts = attempts + $5,
		         error_code = $6,
		         error_message = $7,
		         next_run_at = coalesce($8, next_run_at),
		         locked_until = CASE WHEN $12 THEN locked_until ELSE NULL END,
		         speech_operation_id = CASE WHEN $9 THEN NULL ELSE coalesce($10, speech_operation_id) END,
		         speech_deadline_at  = CASE WHEN $9 THEN NULL ELSE coalesce($11, speech_deadline_at) END,
		         updated_at = now()
		     WHERE id = $1 AND claim_id = $2 AND status = $3 AND locked_until > clock_timestamp()
		     RETURNING id
		 )
		 INSERT INTO job_status_history (job_id, from_status, to_status, error_code)
		 SELECT id, $3, $4, $6 FROM upd`,
		id, claimID, string(from), string(to),
		opts.AttemptsDelta, nullableString(opts.ErrorCode), nullableString(opts.ErrorMessage),
		opts.NextRunAt, opts.SpeechPair == usecase.SpeechPairClear,
		nullableString(opts.SpeechOperationID), nullableTime(opts.SpeechDeadlineAt), active)
	if err != nil {
		return fmt.Errorf("postgres: transition job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// ReleaseExpired применяет доменную политику к истёкшим арендам: created либо failed.
func (r *JobRepository) ReleaseExpired(ctx context.Context, policy domain.RecoveryPolicy) (usecase.Released, error) {
	q := querierFrom(ctx, r.pool)
	rows, err := q.Query(ctx,
		`SELECT id, recovery_returns FROM jobs
		 WHERE status IN ('processing', 'transcribed', 'summarized')
		   AND locked_until <= clock_timestamp()
		 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return usecase.Released{}, fmt.Errorf("postgres: select expired jobs: %w", err)
	}
	defer rows.Close()
	var ids []int64
	var targets []string
	for rows.Next() {
		var id, returns int64
		if err = rows.Scan(&id, &returns); err != nil {
			return usecase.Released{}, fmt.Errorf("postgres: scan expired job: %w", err)
		}
		ids = append(ids, id)
		targets = append(targets, string(policy.Target(returns)))
	}
	if err = rows.Err(); err != nil {
		return usecase.Released{}, fmt.Errorf("postgres: expired jobs rows: %w", err)
	}
	if len(ids) == 0 {
		return usecase.Released{}, nil
	}
	resultRows, err := q.Query(ctx,
		`WITH decisions AS (
		     SELECT id, target FROM unnest($1::bigint[], $2::text[]) AS d(id, target)
		 ), expired AS (
		     SELECT j.id, j.status, d.target::job_status AS target FROM jobs j
		     JOIN decisions d ON d.id = j.id
		     WHERE j.status IN ('processing', 'transcribed', 'summarized')
		       AND j.locked_until <= clock_timestamp()
		 ), upd AS (
		     UPDATE jobs j
		     SET status = expired.target, locked_until = NULL,
		         recovery_returns = j.recovery_returns + CASE WHEN expired.target = 'created' THEN 1 ELSE 0 END,
		         error_code = CASE WHEN expired.target = 'failed' THEN $3 ELSE j.error_code END,
		         error_message = CASE WHEN expired.target = 'failed' THEN $3 ELSE j.error_message END,
		         next_run_at = clock_timestamp(), updated_at = now()
		     FROM expired
		     WHERE j.id = expired.id
		     RETURNING j.id, j.meeting_id, expired.status AS from_status, j.status AS to_status
		 ), hist AS (
		     INSERT INTO job_status_history (job_id, from_status, to_status, error_code)
		     SELECT id, from_status, to_status, CASE WHEN to_status = 'failed' THEN $3 END FROM upd
		 )
		 SELECT upd.to_status, upd.meeting_id, u.id, u.platform, u.external_id
		 FROM upd
		 JOIN meetings m ON m.id = upd.meeting_id
		 JOIN users u ON u.id = m.user_id`,
		ids, targets, domain.RecoveryLimitExceeded)
	if err != nil {
		return usecase.Released{}, fmt.Errorf("postgres: release expired jobs: %w", err)
	}
	defer resultRows.Close()
	var released usecase.Released
	for resultRows.Next() {
		var toStatus, platform string
		var meetingID, userID int64
		var externalID string
		if err = resultRows.Scan(&toStatus, &meetingID, &userID, &platform, &externalID); err != nil {
			return usecase.Released{}, fmt.Errorf("postgres: scan released job: %w", err)
		}
		if domain.JobStatus(toStatus) == domain.StatusFailed {
			released.Failed = append(released.Failed, usecase.FailedJob{
				MeetingID: meetingID,
				Owner:     domain.User{ID: userID, Platform: domain.Platform(platform), ExternalID: externalID},
				Reason:    domain.RecoveryLimitExceeded,
			})
			continue
		}
		released.Returned++
	}
	if err = resultRows.Err(); err != nil {
		return usecase.Released{}, fmt.Errorf("postgres: released jobs rows: %w", err)
	}
	return released, nil
}

// lockJob берёт строку задачи под блокировку в текущей транзакции; отсутствие строки → ErrLeaseLost.
func lockJob(ctx context.Context, q querier, id int64) error {
	var lockedID int64
	err := q.QueryRow(ctx, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, id).Scan(&lockedID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("postgres: lock job: %w", err)
	}
	return nil
}

func nullableString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}
