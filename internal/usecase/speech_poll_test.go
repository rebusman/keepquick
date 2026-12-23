//nolint:testpackage // Использует fake-порты сценария без сторонних пакетов.
package usecase

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"keepquick/internal/domain"
)

type speechTestClock struct{ now time.Time }

func (c speechTestClock) Now() time.Time { return c.now }

type procAsyncSpeech struct {
	*procSpeech

	done         bool
	err          error
	id           string
	onStatus     func(context.Context)
	onResult     func()
	resultBudget time.Duration
}

func (f *procAsyncSpeech) Status(ctx context.Context, id string) (bool, error) {
	f.id = id
	if f.onStatus != nil {
		f.onStatus(ctx)
	}
	return f.done, f.err
}

func (f *procAsyncSpeech) Result(ctx context.Context, id string) (domain.Transcript, error) {
	if deadline, ok := ctx.Deadline(); ok {
		f.resultBudget = time.Until(deadline)
	}
	if f.onResult != nil {
		f.onResult()
	}
	return f.procSpeech.Result(ctx, id)
}

func testProviderRetries() ProcessJobOption {
	return WithProviderRetries(domain.RetryPolicy{
		MaxAttempts: 5, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
	}, func() float64 { return 0.5 })
}

func TestAsyncSpeechResumesSavedOperation(t *testing.T) {
	f := newProcFixture()
	clock := &speechTestClock{now: time.Unix(100, 0)}
	f.speech.op.Completed = false
	f.speech.result.Text = "recording"
	speech := &procAsyncSpeech{procSpeech: f.speech}
	p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())
	job := domain.Job{ID: 1, MeetingID: 1, ClaimID: 1, Status: domain.StatusProcessing}
	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated || len(f.jobs.opts) != 1 {
		t.Fatalf("submit: %s %v", status, err)
	}
	opts := f.jobs.opts[0]
	if opts.SpeechPair != SpeechPairSet || opts.SpeechOperationID != "op-1" ||
		!opts.SpeechDeadlineAt.Equal(clock.now.Add(time.Minute)) {
		t.Fatalf("submit opts: %+v", opts)
	}
	job.ClaimID++
	job.SpeechOperationID = opts.SpeechOperationID
	job.SpeechDeadlineAt = opts.SpeechDeadlineAt
	clock.now = clock.now.Add(5 * time.Second)
	speech.err = ErrUnavailable
	status, err = p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated || len(f.jobs.opts) != 2 {
		t.Fatalf("temporary status failure: %s %v, opts=%+v", status, err, f.jobs.opts)
	}
	retry := f.jobs.opts[1]
	if retry.SpeechPair != SpeechPairKeep || retry.AttemptsDelta != 1 || retry.ErrorCode != "provider_unavailable" ||
		retry.NextRunAt == nil || !retry.NextRunAt.Equal(clock.now.Add(10*time.Second)) {
		t.Fatalf("temporary status failure did not use retry policy: %+v", retry)
	}
	clock.now = *retry.NextRunAt
	job.Attempts += retry.AttemptsDelta
	job.ClaimID++
	speech.done, speech.err = true, nil
	status, err = p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusTranscribed || speech.id != "op-1" || f.speech.submits != 1 {
		t.Fatalf("resume: %s %v, id=%q submits=%d", status, err, speech.id, f.speech.submits)
	}
	if f.results.transcript == nil || f.results.transcript.Text != "recording" ||
		len(f.jobs.opts) != 3 || f.jobs.opts[2].SpeechPair != SpeechPairClear {
		t.Fatalf("result or pair not saved: %+v; %+v", f.results.transcript, f.jobs.opts)
	}
}

func TestAsyncSpeechDropsExpiredOperation(t *testing.T) {
	f := newProcFixture()
	clock := speechTestClock{now: time.Unix(100, 0)}
	speech := &procAsyncSpeech{procSpeech: f.speech, done: true}
	p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())
	job := domain.Job{
		ID: 1, ClaimID: 1, Status: domain.StatusProcessing, SpeechOperationID: "op-1", SpeechDeadlineAt: clock.now,
	}
	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated || speech.id != "" || f.results.transcript != nil ||
		len(f.jobs.opts) != 1 || f.jobs.opts[0].SpeechPair != SpeechPairClear {
		t.Fatalf("expiry: %s %v, id=%q opts=%+v", status, err, speech.id, f.jobs.opts)
	}
	retry := f.jobs.opts[0]
	if retry.AttemptsDelta != 1 || retry.ErrorCode != "timeout" ||
		retry.NextRunAt == nil || !retry.NextRunAt.Equal(clock.now.Add(10*time.Second)) {
		t.Fatalf("expired operation did not use retry policy: %+v", retry)
	}
}

func TestAsyncSpeechRejectsResultAtDeadline(t *testing.T) {
	f := newProcFixture()
	clock := &speechTestClock{now: time.Unix(100, 0)}
	deadline := clock.now.Add(time.Second)
	f.speech.result.Text = "late response"
	speech := &procAsyncSpeech{
		procSpeech: f.speech, done: true, onResult: func() { clock.now = deadline },
	}
	p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())
	job := domain.Job{
		ID: 1, ClaimID: 1, Status: domain.StatusProcessing, Attempts: 4,
		SpeechOperationID: "op-1", SpeechDeadlineAt: deadline,
	}
	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusFailed || speech.id != "op-1" || f.results.transcript != nil ||
		len(f.jobs.opts) != 1 || f.jobs.opts[0].SpeechPair != SpeechPairClear {
		t.Fatalf("late result: %s %v, id=%q opts=%+v", status, err, speech.id, f.jobs.opts)
	}
	if opts := f.jobs.opts[0]; opts.AttemptsDelta != 1 || opts.ErrorCode != "timeout" || opts.NextRunAt != nil {
		t.Fatalf("late result did not exhaust retries: %+v", opts)
	}
}

func TestAsyncSpeechBoundsEachCallByRemainingTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProcFixture()
		clock := &speechTestClock{now: time.Unix(100, 0)}
		speech := &procAsyncSpeech{procSpeech: f.speech, done: true}
		speech.onStatus = func(ctx context.Context) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 8*time.Second {
				t.Fatalf("Status budget = %v, want 8s", time.Until(deadline))
			}
			clock.now = clock.now.Add(5 * time.Second)
		}
		p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
			WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())
		job := domain.Job{
			ID: 1, ClaimID: 1, Status: domain.StatusProcessing,
			SpeechOperationID: "op-1", SpeechDeadlineAt: clock.now.Add(8 * time.Second),
		}
		status, err := p.ProcessJob(t.Context(), job)
		if err != nil || status != domain.StatusTranscribed || speech.resultBudget != 3*time.Second {
			t.Fatalf("Result: status=%s err=%v budget=%v", status, err, speech.resultBudget)
		}
	})
}

func TestRecoveredSpeechOperationContinuesUntilDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProcFixture()
		clock := &speechTestClock{now: time.Unix(1000, 0)}
		f.speech.op.Completed = false
		speech := &procAsyncSpeech{procSpeech: f.speech}
		p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
			WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())

		job := domain.Job{ID: 1, MeetingID: 1, ClaimID: 1, Status: domain.StatusProcessing}
		status, err := p.ProcessJob(t.Context(), job)
		if err != nil || status != domain.StatusCreated || len(f.jobs.opts) != 1 {
			t.Fatalf("submit: %s %v opts=%+v", status, err, f.jobs.opts)
		}
		pair := f.jobs.opts[0]
		if pair.SpeechPair != SpeechPairSet || pair.SpeechOperationID != "op-1" {
			t.Fatalf("pair not saved: %+v", pair)
		}
		deadline := pair.SpeechDeadlineAt

		recovered := domain.Job{
			ID: 1, MeetingID: 1, ClaimID: 2, Status: domain.StatusProcessing, Attempts: 0,
			SpeechOperationID: pair.SpeechOperationID, SpeechDeadlineAt: deadline,
		}
		clock.now = clock.now.Add(2 * time.Second)
		remaining := deadline.Sub(clock.now)

		speech.done = true
		speech.onStatus = func(ctx context.Context) {
			d, ok := ctx.Deadline()
			if !ok || time.Until(d) != remaining {
				t.Fatalf("Status budget = %v, want %v of the absolute deadline", time.Until(d), remaining)
			}
		}
		status, err = p.ProcessJob(t.Context(), recovered)
		if err != nil || status != domain.StatusTranscribed || speech.id != "op-1" ||
			f.speech.submits != 1 || len(f.jobs.opts) != 2 || f.jobs.opts[1].SpeechPair != SpeechPairClear {
			t.Fatalf("continuation: %s %v id=%q submits=%d opts=%+v",
				status, err, speech.id, f.speech.submits, f.jobs.opts)
		}
		if speech.resultBudget != remaining {
			t.Fatalf("Result budget = %v, want %v of the absolute deadline", speech.resultBudget, remaining)
		}
		if !recovered.SpeechDeadlineAt.Equal(deadline) {
			t.Fatal("the absolute deadline must not move on recovery")
		}
	})
}

func TestRecoveredSpeechOperationExpiredAfterDeadline(t *testing.T) {
	f := newProcFixture()
	clock := speechTestClock{now: time.Unix(1000, 0)}
	speech := &procAsyncSpeech{procSpeech: f.speech, done: true}
	p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())

	recovered := domain.Job{
		ID: 1, MeetingID: 1, ClaimID: 2, Status: domain.StatusProcessing, Attempts: 0,
		SpeechOperationID: "op-1", SpeechDeadlineAt: clock.now.Add(-30 * time.Second),
	}
	status, err := p.ProcessJob(t.Context(), recovered)
	if err != nil || status != domain.StatusCreated || speech.id != "" || f.results.transcript != nil {
		t.Fatalf("expiry: %s %v id=%q transcript=%v", status, err, speech.id, f.results.transcript)
	}
	opts := f.jobs.opts[0]
	if opts.SpeechPair != SpeechPairClear || opts.AttemptsDelta != 1 || opts.ErrorCode != "timeout" ||
		opts.NextRunAt == nil || !opts.NextRunAt.Equal(clock.now.Add(10*time.Second)) {
		t.Fatalf("expired operation must apply the existing retry policy: %+v", opts)
	}
	if f.speech.submits != 0 {
		t.Fatalf("expired operation must not be resubmitted, submits=%d", f.speech.submits)
	}
}

func TestSpeechUnusableInputAndIncompatibleOperation(t *testing.T) {
	clock := speechTestClock{now: time.Unix(100, 0)}
	for _, tt := range []struct {
		name        string
		submitErr   error
		operationID string
		wantStatus  domain.JobStatus
		wantCode    string
	}{
		{name: "missing recording", submitErr: errors.Join(errors.New("open audio"), domain.ErrFileNotFound),
			wantStatus: domain.StatusFailed, wantCode: "recording_missing"},
		{name: "awaiting sync result", wantStatus: domain.StatusCreated, wantCode: "provider_unavailable"},
		{name: "saved pair with sync client", operationID: "op-1",
			wantStatus: domain.StatusCreated, wantCode: "provider_unavailable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newProcFixture()
			f.speech.op.Completed = false
			f.speech.submitErr = tt.submitErr
			p := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
				WithSpeechPolling(clock, 5*time.Second, time.Minute), testProviderRetries())
			job := domain.Job{
				ID: 1, ClaimID: 1, Status: domain.StatusProcessing,
				SpeechOperationID: tt.operationID, SpeechDeadlineAt: clock.now.Add(time.Minute),
			}
			status, err := p.ProcessJob(t.Context(), job)
			if err != nil || status != tt.wantStatus || len(f.jobs.opts) != 1 {
				t.Fatalf("status=%s err=%v opts=%+v", status, err, f.jobs.opts)
			}
			opts := f.jobs.opts[0]
			if opts.AttemptsDelta != 1 || opts.ErrorCode != tt.wantCode || opts.SpeechPair != SpeechPairKeep {
				t.Fatalf("transition: %+v", opts)
			}
			if tt.wantStatus == domain.StatusFailed && opts.NextRunAt != nil {
				t.Fatalf("terminal error scheduled a retry: %+v", opts)
			}
			if tt.wantStatus == domain.StatusCreated &&
				(opts.NextRunAt == nil || !opts.NextRunAt.Equal(clock.now.Add(10*time.Second))) {
				t.Fatalf("transient error did not use retry policy: %+v", opts)
			}
		})
	}
}

func TestAsyncSpeechClearsFailedOperationBeforeRetry(t *testing.T) {
	f := newProcFixture()
	clock := speechTestClock{now: time.Unix(100, 0)}
	speech := &procAsyncSpeech{procSpeech: f.speech, err: ErrSpeechOperationFailed}
	p := NewProcessJob(f.jobs, f.results, speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute),
		WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 5, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
		}, func() float64 { return 0.5 }))
	job := domain.Job{
		ID: 1, ClaimID: 1, Status: domain.StatusProcessing,
		SpeechOperationID: "op-1", SpeechDeadlineAt: clock.now.Add(time.Minute),
	}
	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated || f.results.transcript != nil || f.speech.submits != 0 {
		t.Fatalf("failed operation: %s %v, opts=%+v", status, err, f.jobs.opts)
	}
	opts := f.jobs.opts[0]
	if opts.SpeechPair != SpeechPairClear || opts.AttemptsDelta != 1 ||
		opts.NextRunAt == nil || !opts.NextRunAt.Equal(clock.now.Add(10*time.Second)) {
		t.Fatalf("retry transition: %+v", opts)
	}
}

func TestProviderErrorQueueTransition(t *testing.T) {
	clock := speechTestClock{now: time.Unix(100, 0)}
	tests := []struct {
		err      error
		attempts int
		want     domain.JobStatus
		delay    time.Duration
	}{
		{RateLimitError{Delay: 40 * time.Second}, 0, domain.StatusCreated, 40 * time.Second},
		{ErrInvalidResponse, 1, domain.StatusCreated, 20 * time.Second},
		{ErrUnavailable, 4, domain.StatusFailed, 0},
		{ClassifyHTTPError(404, ""), 0, domain.StatusFailed, 0},
		{ClassifyHTTPError(401, ""), 0, domain.StatusFailed, 0},
		{ClassifyHTTPError(403, ""), 0, domain.StatusFailed, 0},
		{ErrUnsupportedInput, 0, domain.StatusFailed, 0},
	}
	for _, tt := range tests {
		t.Run(tt.err.Error(), func(t *testing.T) {
			f := newProcFixture()
			f.speech.submitErr = tt.err
			p := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
				WithSpeechPolling(clock, 5*time.Second, time.Minute),
				WithProviderRetries(domain.RetryPolicy{
					MaxAttempts: 5, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
				}, func() float64 { return 0.5 }))
			job := domain.Job{ID: 1, ClaimID: 1, Status: domain.StatusProcessing, Attempts: tt.attempts}
			status, err := p.ProcessJob(t.Context(), job)
			if err != nil || status != tt.want || f.results.transcript != nil || f.speech.submits != 1 {
				t.Fatalf("status=%s err=%v saves=%+v submits=%d", status, err, f.results.transcript, f.speech.submits)
			}
			opts := f.jobs.opts[0]
			if opts.AttemptsDelta != 1 || opts.ErrorCode == "" {
				t.Fatalf("missing attempt or error code: %+v", opts)
			}
			if tt.delay > 0 && (opts.NextRunAt == nil || !opts.NextRunAt.Equal(clock.now.Add(tt.delay))) {
				t.Fatalf("next run=%v, want %s", opts.NextRunAt, clock.now.Add(tt.delay))
			}
		})
	}
}

func TestTranscriptTooLongIsTerminalFromTranscribed(t *testing.T) {
	f := newProcFixture()
	clock := speechTestClock{now: time.Unix(100, 0)}
	p := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute),
		WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 5, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
		}, func() float64 { return 0.5 }))
	job := domain.Job{ID: 1, MeetingID: 2, ClaimID: 3, Status: domain.StatusTranscribed, Attempts: 0}

	wrapped := fmt.Errorf("summarize: %w", domain.ErrTranscriptTooLong)
	status, err := p.providerFailure(t.Context(), job, wrapped, false)
	if err != nil || status != domain.StatusFailed {
		t.Fatalf("status=%s err=%v, want failed without error return", status, err)
	}
	if len(f.jobs.transitions) != 1 || f.jobs.transitions[0] != domain.StatusFailed {
		t.Fatalf("want single transcribed → failed transition, got %v", f.jobs.transitions)
	}
	opts := f.jobs.opts[0]
	if opts.ErrorCode != "transcript_too_long" {
		t.Fatalf("error code = %q, want transcript_too_long", opts.ErrorCode)
	}
	if opts.NextRunAt != nil {
		t.Fatalf("terminal transcript_too_long must not schedule a retry: %+v", opts)
	}
	if opts.AttemptsDelta != 1 {
		t.Fatalf("terminal failure records the attempt: %+v", opts)
	}
	if f.results.summary != nil {
		t.Fatal("no summary may be saved for an over-limit transcript")
	}
}
