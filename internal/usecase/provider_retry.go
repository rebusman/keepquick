package usecase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"keepquick/internal/domain"
)

const providerTransitionTimeout = 3 * time.Second

// WithProviderRetries настраивает политику очереди для внешних провайдеров.
func WithProviderRetries(policy domain.RetryPolicy, jitter func() float64) ProcessJobOption {
	return func(p *ProcessJob) {
		p.retry = &policy
		p.jitter = jitter
	}
}

func (p *ProcessJob) providerFailure(
	ctx context.Context, job domain.Job, err error, clearSpeech bool,
) (domain.JobStatus, error) {
	if p.retry == nil {
		return job.Status, err
	}
	if cause := context.Cause(ctx); errors.Is(cause, domain.ErrLeaseLost) {
		return job.Status, domain.ErrLeaseLost
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), providerTransitionTimeout)
		defer cancel()
		return p.moveSpeechJob(cleanup, job, domain.StatusCreated, TransitionOpts{})
	}
	code, retryable := ProviderErrorCode(err)
	if code == "" {
		return job.Status, err
	}
	opts := TransitionOpts{AttemptsDelta: 1, ErrorCode: code, ErrorMessage: code}
	if clearSpeech {
		opts.SpeechPair = SpeechPairClear
	}
	target := domain.StatusFailed
	if retryable && p.retry.CanRetry(job.Attempts+1) {
		if p.clock == nil {
			return job.Status, fmt.Errorf("provider retries require a clock: %w", err)
		}
		next := p.retryAt(job.Attempts, err)
		opts.NextRunAt = &next
		target = domain.StatusCreated
	}
	if p.logger != nil {
		p.logger.WarnContext(ctx, "provider retry decision", "error_code", code,
			"retry", target == domain.StatusCreated, "next_status", target)
	}
	if ctx.Err() != nil {
		persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), providerTransitionTimeout)
		defer cancel()
		return p.moveSpeechJob(persist, job, target, opts)
	}
	return p.moveSpeechJob(ctx, job, target, opts)
}

func (p *ProcessJob) retryAt(attempts int, err error) time.Time {
	now := p.clock.Now()
	if rate, ok := errors.AsType[RateLimitError](err); ok {
		if rate.Delay > 0 {
			return now.Add(rate.Delay)
		}
		if !rate.Until.IsZero() {
			if rate.Until.Before(now) {
				return now
			}
			return rate.Until
		}
	}
	return now.Add(p.retry.Delay(attempts, p.jitter()))
}

// ProviderErrorCode классифицирует известные ошибки, не раскрывая текст внешней ошибки.
func ProviderErrorCode(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrFileNotFound):
		return "recording_missing", false
	case errors.Is(err, domain.ErrUnsupportedFormat):
		return "unsupported_format", false
	case errors.Is(err, ErrUnsupportedInput):
		return "unsupported_input", false
	case errors.Is(err, domain.ErrTranscriptTooLong):
		return domain.TranscriptTooLongCode, false
	case errors.Is(err, ErrProviderAuth), errors.Is(err, ErrProviderConfig):
		return "provider_misconfigured", false
	case errors.Is(err, ErrProviderTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout", true
	case errors.Is(err, ErrRateLimited):
		return "provider_rate_limited", true
	case errors.Is(err, ErrInvalidResponse):
		return "provider_invalid_response", true
	case errors.Is(err, ErrUnavailable), errors.Is(err, ErrSpeechOperationFailed):
		return "provider_unavailable", true
	default:
		return "", false
	}
}
