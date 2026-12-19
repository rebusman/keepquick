package usecase

import (
	"context"
	"fmt"

	"keepquick/internal/domain"
)

// RetryMeeting — сценарий ручного повтора обработки встречи владельца.
type RetryMeeting struct {
	jobs   JobRepository
	tx     TxManager
	signal JobSignal
}

// NewRetryMeeting собирает сценарий ручного повтора.
func NewRetryMeeting(jobs JobRepository, tx TxManager, signal JobSignal) *RetryMeeting {
	return &RetryMeeting{jobs: jobs, tx: tx, signal: signal}
}

// RetryMeeting возвращает встречу владельца из failed в created со сбросом попыток.
func (r *RetryMeeting) RetryMeeting(ctx context.Context, owner, id int64) (domain.JobStatus, error) {
	var status domain.JobStatus
	err := r.tx.WithinTx(ctx, func(ctx context.Context) error {
		var requeueErr error
		status, requeueErr = r.jobs.Requeue(ctx, owner, id)
		if requeueErr != nil {
			return fmt.Errorf("requeue: %w", requeueErr)
		}
		return nil
	})
	if err != nil {
		return status, fmt.Errorf("retry meeting: %w", err)
	}
	r.signal.Wake()
	return status, nil
}
