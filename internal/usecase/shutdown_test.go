//nolint:testpackage // depguard: тесты usecase используют stdlib и fake-порты.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type shutdownSpeech struct {
	SpeechRecognizer

	cancel context.CancelCauseFunc
	cause  error
	result bool
}

func (s shutdownSpeech) Submit(ctx context.Context, _ domain.AudioRef) (SpeechOperation, error) {
	if s.result {
		return SpeechOperation{ID: "op", Completed: true}, nil
	}
	s.cancel(s.cause)
	return SpeechOperation{}, ctx.Err()
}

func (s shutdownSpeech) Result(ctx context.Context, _ string) (domain.Transcript, error) {
	s.cancel(s.cause)
	return domain.Transcript{}, ctx.Err()
}

type shutdownLLM struct {
	LLM

	cancel context.CancelCauseFunc
	cause  error
}

func (l shutdownLLM) Summarize(ctx context.Context, _ string) (domain.Summary, error) {
	l.cancel(l.cause)
	return domain.Summary{}, ctx.Err()
}

type shutdownTx struct {
	t     *testing.T
	calls int
}

func (tx *shutdownTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	tx.calls++
	if ctx.Err() != nil || context.Cause(ctx) != nil {
		tx.t.Fatal("shutdown transaction inherited cancellation")
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > 3*time.Second {
		tx.t.Fatal("shutdown transaction must have a fresh bounded deadline")
	}
	return fn(ctx)
}

func TestProcessJobShutdownPreservesAttempts(t *testing.T) {
	for _, stage := range []string{"submit", "result", "llm"} {
		t.Run(stage, func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				cause error
			}{
				{name: "shutdown"},
				{name: "lease_lost", cause: domain.ErrLeaseLost},
			} {
				t.Run(tc.name, func(t *testing.T) {
					runShutdownCase(t, stage, tc.cause)
				})
			}
		})
	}
}

func runShutdownCase(t *testing.T, stage string, cause error) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	f := newProcFixture()
	tx := &shutdownTx{t: t}
	job := domain.Job{ID: 1, MeetingID: 10, ClaimID: 7, Attempts: 2, Status: domain.StatusProcessing}
	if stage == "llm" {
		job.Status = domain.StatusTranscribed
		f.results.transcript = &domain.Transcript{Text: "saved"}
	}
	uc := NewProcessJob(f.jobs, f.results,
		shutdownSpeech{cancel: cancel, cause: cause, result: stage == "result"},
		shutdownLLM{cancel: cancel, cause: cause}, tx, time.Minute, time.Minute,
		WithProviderRetries(domain.RetryPolicy{}, func() float64 {
			t.Fatal("cancellation must not calculate retry backoff")
			return 0
		}))
	status, err := uc.ProcessJob(ctx, job)
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("provider did not cancel the active step")
	}
	if cause != nil {
		if !errors.Is(err, domain.ErrLeaseLost) || status != job.Status ||
			tx.calls != 0 || len(f.jobs.opts) != 0 {
			t.Fatalf("lease loss ran shutdown: status=%s err=%v tx=%d opts=%v", status, err, tx.calls, f.jobs.opts)
		}
		return
	}
	if err != nil || status != domain.StatusCreated || tx.calls != 1 || len(f.jobs.transitions) != 1 {
		t.Fatalf("shutdown = %s, %v; tx=%d transitions=%v", status, err, tx.calls, f.jobs.transitions)
	}
	if f.jobs.transitions[0] != domain.StatusCreated || f.jobs.opts[0] != (TransitionOpts{}) {
		t.Fatalf("shutdown must preserve attempts and avoid provider error/backoff: %+v", f.jobs.opts)
	}
	if f.results.summary != nil || (stage != "llm" && f.results.transcript != nil) {
		t.Fatal("cancelled provider result was saved")
	}
}
