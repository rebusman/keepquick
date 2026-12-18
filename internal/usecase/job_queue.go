package usecase

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"keepquick/internal/domain"
)

// JobQueue — сценарии очереди задач для воркера.
type JobQueue struct {
	jobs     JobRepository
	tx       TxManager
	recovery domain.RecoveryPolicy
	notify   notifySender
	logger   *slog.Logger
}

// JobQueueOption настраивает сценарии очереди.
type JobQueueOption func(*JobQueue)

// WithQueueNotifier подключает уведомления о failed из восстановления с таймаутом NOTIFY_TIMEOUT.
func WithQueueNotifier(n Notifier, timeout time.Duration) JobQueueOption {
	return func(q *JobQueue) {
		q.notify = notifySender{notifier: n, timeout: timeout}
	}
}

// WithQueueLogger включает безопасные события сценариев очереди.
func WithQueueLogger(logger *slog.Logger) JobQueueOption {
	return func(q *JobQueue) {
		q.logger = logger
	}
}

// QueueStats — снимок очереди, возраст в котором измерен по времени БД.
type QueueStats struct {
	ByStatus            map[domain.JobStatus]int64
	OldestUnfinishedAge time.Duration
}

// NewJobQueue собирает сценарии очереди с явно заданной политикой восстановления.
func NewJobQueue(jobs JobRepository, tx TxManager, policy domain.RecoveryPolicy, options ...JobQueueOption) *JobQueue {
	q := &JobQueue{jobs: jobs, tx: tx, recovery: policy}
	for _, option := range options {
		option(q)
	}
	return q
}

// QueueStats читает системную статистику очереди.
func (q *JobQueue) QueueStats(ctx context.Context) (QueueStats, error) {
	stats, err := q.jobs.Stats(ctx)
	if err != nil {
		return QueueStats{}, fmt.Errorf("queue stats: %w", err)
	}
	return stats, nil
}

// ClaimJobs захватывает не больше limit готовых задач с арендой lease.
func (q *JobQueue) ClaimJobs(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	jobs, err := q.jobs.Claim(ctx, limit, lease)
	if err != nil {
		return nil, fmt.Errorf("claim jobs: %w", err)
	}
	return jobs, nil
}

// ExtendLease продлевает аренду текущего захвата задачи.
func (q *JobQueue) ExtendLease(ctx context.Context, id int64, claimID int64, lease time.Duration) error {
	err := q.tx.WithinTx(ctx, func(txCtx context.Context) error {
		return q.jobs.Extend(txCtx, id, claimID, lease)
	})
	if err != nil {
		return fmt.Errorf("extend lease: %w", err)
	}
	return nil
}

// RecoverJobs возвращает истёкшие аренды в created либо завершает их в failed по политике
// восстановления с атомарной историей, не расходуя attempts.
func (q *JobQueue) RecoverJobs(ctx context.Context) (int, error) {
	var released Released
	err := q.tx.WithinTx(ctx, func(ctx context.Context) error {
		r, err := q.jobs.ReleaseExpired(ctx, q.recovery)
		if err != nil {
			return fmt.Errorf("release expired: %w", err)
		}
		released = r
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("recover jobs: %w", err)
	}
	q.notifyFailedBatch(ctx, released.Failed)
	return released.Returned, nil
}

// notifyFailedBatch отправляет уведомления о failed одного прохода восстановления в общем бюджете
// NOTIFY_TIMEOUT с приоритетом остановки: один контекст на пакет наследует отмену вызывающего
// контекста, каждая отправка ограничена оставшимся общим временем, новый полный бюджет получателю
// не выдаётся.
func (q *JobQueue) notifyFailedBatch(ctx context.Context, failed []FailedJob) {
	if q.notify.notifier == nil || len(failed) == 0 {
		return
	}
	batchCtx, cancel := context.WithTimeout(ctx, q.notify.timeout)
	defer cancel()
	for i, f := range failed {
		if batchCtx.Err() != nil {
			if q.logger != nil {
				q.logger.WarnContext(ctx, "recovery notifications truncated",
					"error_code", "notify_batch_truncated", "skipped", len(failed)-i)
			}
			return
		}
		q.notify.notifier.Notify(batchCtx, f.Owner,
			NotifyEvent{Kind: NotifyFailed, MeetingID: f.MeetingID, Reason: f.Reason})
	}
}
