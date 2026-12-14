package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"keepquick/internal/domain"
)

// ProcessJobOption меняет параметры запускающего контура обработки.
type ProcessJobOption func(*ProcessJob)

// WithSpeechPolling задаёт интервал опроса и полный бюджет операции.
func WithSpeechPolling(clock Clock, interval, maxWait time.Duration) ProcessJobOption {
	return func(p *ProcessJob) {
		p.clock = clock
		p.pollInterval = interval
		p.speechMaxWait = maxWait
	}
}

func (p *ProcessJob) asyncSpeech() (AsyncSpeechRecognizer, error) {
	speech, ok := p.speech.(AsyncSpeechRecognizer)
	if !ok {
		return nil, fmt.Errorf("%w: missing async speech status", ErrUnavailable)
	}
	if p.clock == nil || p.pollInterval <= 0 || p.speechMaxWait <= 0 {
		return nil, fmt.Errorf("%w: missing speech polling configuration", ErrProviderAuth)
	}
	return speech, nil
}

func (p *ProcessJob) pollSpeech(ctx context.Context, job domain.Job) (domain.JobStatus, error) {
	speech, err := p.asyncSpeech()
	if err != nil {
		return p.providerFailure(ctx, job, err, false)
	}
	remaining := job.SpeechDeadlineAt.Sub(p.clock.Now())
	if remaining <= 0 {
		return p.finishSpeech(ctx, job, "timeout")
	}
	statusCtx, cancelStatus := context.WithTimeout(ctx, min(remaining, p.speechTimeout))
	done, err := speech.Status(statusCtx, job.SpeechOperationID)
	cancelStatus()
	if err != nil {
		return p.handlePollError(ctx, job, err)
	}
	remaining = job.SpeechDeadlineAt.Sub(p.clock.Now())
	if remaining <= 0 {
		return p.finishSpeech(ctx, job, "timeout")
	}
	if !done {
		return p.deferSpeech(ctx, job, TransitionOpts{}, job.SpeechDeadlineAt)
	}
	resultCtx, cancelResult := context.WithTimeout(ctx, min(remaining, p.speechTimeout))
	tr, err := speech.Result(resultCtx, job.SpeechOperationID)
	cancelResult()
	if err != nil {
		return p.handlePollError(ctx, job, err)
	}
	if !p.clock.Now().Before(job.SpeechDeadlineAt) {
		return p.finishSpeech(ctx, job, "timeout")
	}
	if err = p.saveTranscript(ctx, job, tr); err != nil {
		return job.Status, err
	}
	return domain.StatusTranscribed, nil
}

func (p *ProcessJob) handlePollError(ctx context.Context, job domain.Job, err error) (domain.JobStatus, error) {
	if p.retry != nil {
		switch {
		case ctx.Err() != nil:
			return p.providerFailure(ctx, job, err, false)
		case !p.clock.Now().Before(job.SpeechDeadlineAt):
			return p.providerFailure(ctx, job, ErrProviderTimeout, true)
		default:
			return p.providerFailure(ctx, job, err, errors.Is(err, ErrSpeechOperationFailed))
		}
	}
	if ctx.Err() != nil {
		return job.Status, fmt.Errorf("speech poll: %w", context.Cause(ctx))
	}
	if !p.clock.Now().Before(job.SpeechDeadlineAt) {
		return p.finishSpeech(ctx, job, "timeout")
	}
	if errors.Is(err, ErrSpeechOperationFailed) {
		return p.finishSpeech(ctx, job, "speech_operation_failed")
	}
	return p.deferSpeech(ctx, job, TransitionOpts{}, job.SpeechDeadlineAt)
}

func (p *ProcessJob) deferSpeech(
	ctx context.Context, job domain.Job, opts TransitionOpts, deadline time.Time,
) (domain.JobStatus, error) {
	next := p.clock.Now().Add(p.pollInterval)
	if deadline.Before(next) {
		next = deadline
	}
	opts.NextRunAt = &next
	return p.moveSpeechJob(ctx, job, domain.StatusCreated, opts)
}

func (p *ProcessJob) finishSpeech(ctx context.Context, job domain.Job, code string) (domain.JobStatus, error) {
	if p.retry != nil {
		return p.providerFailure(ctx, job, ErrProviderTimeout, true)
	}
	return p.moveSpeechJob(ctx, job, domain.StatusFailed, TransitionOpts{
		AttemptsDelta: 1, ErrorCode: code, ErrorMessage: code, SpeechPair: SpeechPairClear,
	})
}

func (p *ProcessJob) moveSpeechJob(
	ctx context.Context, job domain.Job, target domain.JobStatus, opts TransitionOpts,
) (domain.JobStatus, error) {
	err := p.tx.WithinTx(ctx, func(ctx context.Context) error {
		err := p.jobs.Transition(ctx, job.ID, job.ClaimID, job.Status, target, opts)
		if err != nil {
			return fmt.Errorf("transition speech job: %w", err)
		}
		return nil
	})
	if err != nil {
		return job.Status, fmt.Errorf("commit speech transition: %w", err)
	}
	if target == domain.StatusFailed {
		p.notifyFinal(ctx, job, NotifyEvent{Kind: NotifyFailed, MeetingID: job.MeetingID, Reason: opts.ErrorCode})
	}
	return target, nil
}
