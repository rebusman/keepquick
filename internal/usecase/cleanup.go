package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"keepquick/internal/domain"
)

// CleanupOptions — параметры попытки очистки и безопасная диагностика.
type CleanupOptions struct {
	Lease         time.Duration
	Timeout       time.Duration
	RetryInterval time.Duration
	Logger        *slog.Logger
}

// CleanupError сохраняет причину ошибки и безопасный контекст для диагностики.
type CleanupError struct {
	JobID     int64
	MeetingID int64
	Code      string
	Err       error
}

// Error возвращает безопасный код и идентификаторы без текста исходной ошибки.
func (e *CleanupError) Error() string {
	return fmt.Sprintf("%s (job_id=%d meeting_id=%d)", e.Code, e.JobID, e.MeetingID)
}

// Unwrap возвращает исходную ошибку для errors.Is и errors.As.
func (e *CleanupError) Unwrap() error { return e.Err }

// Cleanup — синхронный сценарий фоновой очистки аудиофайла.
type Cleanup struct {
	queue CleanupQueue
	files FileStore
	tx    TxManager
	clock Clock
	opts  CleanupOptions
}

// NewCleanup собирает сценарий очистки.
func NewCleanup(queue CleanupQueue, files FileStore, tx TxManager, clock Clock, opts CleanupOptions) *Cleanup {
	return &Cleanup{queue: queue, files: files, tx: tx, clock: clock, opts: opts}
}

// ProcessCleanup выполняет не более одной попытки очистки; false — готовых заданий нет.
func (c *Cleanup) ProcessCleanup(ctx context.Context) (bool, error) {
	if c.opts.Logger != nil {
		c.opts.Logger.DebugContext(ctx, "claim started")
	}
	claimCtx, cancelClaim := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancelClaim()
	job, ok, err := c.queue.Claim(claimCtx, c.opts.Lease)
	if err != nil {
		return false, &CleanupError{Code: "cleanup_claim_failed", Err: err}
	}
	if !ok {
		return false, nil
	}
	fileCtx, cancelFile := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancelFile()
	fileErr := c.files.Delete(fileCtx, job.FileKey)
	confirmCtx, cancelConfirm := context.WithTimeout(context.WithoutCancel(ctx), c.opts.Timeout)
	defer cancelConfirm()
	if fileErr != nil {
		if ctx.Err() != nil {
			return true, nil
		}
		return true, c.postpone(confirmCtx, job, fileErr)
	}
	err = c.tx.WithinTx(confirmCtx, func(ctx context.Context) error {
		return c.queue.Complete(ctx, job.ID, job.ClaimID)
	})
	if errors.Is(err, domain.ErrLeaseLost) {
		return true, nil
	}
	if err != nil {
		return true, &CleanupError{JobID: job.ID, MeetingID: job.MeetingID, Code: "cleanup_complete_failed", Err: err}
	}
	if c.opts.Logger != nil {
		c.opts.Logger.DebugContext(ctx, "job completed", "job_id", job.ID, "meeting_id", job.MeetingID)
	}
	return true, nil
}

func (c *Cleanup) postpone(ctx context.Context, job domain.CleanupJob, fileErr error) error {
	next := c.clock.Now().Add(c.opts.RetryInterval)
	err := c.tx.WithinTx(ctx, func(ctx context.Context) error {
		return c.queue.Postpone(ctx, job.ID, job.ClaimID, next)
	})
	if errors.Is(err, domain.ErrLeaseLost) {
		return nil
	}
	if err != nil {
		return &CleanupError{JobID: job.ID, MeetingID: job.MeetingID, Code: "cleanup_postpone_failed", Err: err}
	}
	if c.opts.Logger != nil {
		c.opts.Logger.WarnContext(ctx, "file cleanup postponed",
			"job_id", job.ID, "meeting_id", job.MeetingID, "error_code", cleanupErrorCode(fileErr))
	}
	return nil
}

func cleanupErrorCode(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "file_delete_failed"
	}
}
