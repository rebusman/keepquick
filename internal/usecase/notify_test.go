//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type notifyCall struct {
	to        domain.User
	event     NotifyEvent
	err       error
	remaining time.Duration
}

type fakeNotifier struct {
	calls []notifyCall
	hook  func()
}

func (f *fakeNotifier) Notify(ctx context.Context, to domain.User, event NotifyEvent) {
	if f.hook != nil {
		f.hook()
	}
	c := notifyCall{to: to, event: event, err: ctx.Err()}
	if deadline, ok := ctx.Deadline(); ok {
		c.remaining = time.Until(deadline)
	}
	f.calls = append(f.calls, c)
}

func (f *fakeNotifier) kinds() []NotifyKind {
	kinds := make([]NotifyKind, 0, len(f.calls))
	for _, c := range f.calls {
		kinds = append(kinds, c.event.Kind)
	}
	return kinds
}

func notifyOwner() domain.User {
	return domain.User{ID: 5, Platform: domain.PlatformTelegram, ExternalID: "100"}
}

func TestProcessJobStartedNotification(t *testing.T) {
	for _, tt := range []struct {
		name       string
		status     domain.JobStatus
		claimID    int64
		wantStarts int
	}{
		{name: "first claim", status: domain.StatusProcessing, claimID: 1, wantStarts: 1},
		{name: "second claim after speech poll", status: domain.StatusProcessing, claimID: 2, wantStarts: 0},
		{name: "claim after recovery", status: domain.StatusProcessing, claimID: 7, wantStarts: 0},
		{name: "transcribed step", status: domain.StatusTranscribed, claimID: 1, wantStarts: 0},
		{name: "summarized step", status: domain.StatusSummarized, claimID: 1, wantStarts: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runStartedNotificationCase(t, tt.status, tt.claimID, tt.wantStarts)
		})
	}
}

func runStartedNotificationCase(t *testing.T, status domain.JobStatus, claimID int64, wantStarts int) {
	t.Helper()
	f := newProcFixture()
	f.results.input.Owner = notifyOwner()
	f.speech.result = domain.Transcript{Text: "текст", Provider: "mock"}
	f.results.transcript = &domain.Transcript{Text: "текст", Provider: "mock"}
	f.results.summary = &domain.Summary{Title: "T", Text: "S", Provider: "mock"}
	n := &fakeNotifier{}
	f.uc = NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithNotifier(n, 10*time.Second))
	job := domain.Job{ID: 1, MeetingID: 10, Status: status, ClaimID: claimID}

	if _, err := f.uc.ProcessJob(t.Context(), job); err != nil {
		t.Fatalf("ProcessJob: %v", err)
	}
	starts := 0
	for _, c := range n.calls {
		if c.event.Kind != NotifyStarted {
			continue
		}
		starts++
		if c.event.MeetingID != 10 || c.to != notifyOwner() {
			t.Fatalf("started event = %+v to %+v, want meeting 10 owner %+v", c.event, c.to, notifyOwner())
		}
	}
	if starts != wantStarts {
		t.Fatalf("started notifications = %d, want %d (all events: %v)", starts, wantStarts, n.kinds())
	}
}

func TestProcessJobFinalNotifications(t *testing.T) {
	t.Run("completed after commit", func(t *testing.T) {
		runCompletedNotificationCase(t, domain.Summary{Title: "Итог", Text: "Выжимка", Provider: "mock"}, "Итог")
	})
	t.Run("completed empty recording", func(t *testing.T) {
		runCompletedNotificationCase(t,
			domain.Summary{Title: domain.NoSpeechText, Text: domain.NoSpeechText, Provider: "system"},
			domain.NoSpeechText)
	})
	for _, tt := range []struct {
		name        string
		stage       string
		providerErr error
		attempts    int
		wantReason  string
	}{
		{name: "attempts exhausted", stage: "submit", providerErr: ErrUnavailable, attempts: 1, wantReason: "provider_unavailable"},
		{name: "terminal unsupported format", stage: "submit", providerErr: ErrUnsupportedInput, attempts: 0, wantReason: "unsupported_format"},
		{name: "terminal provider auth", stage: "submit", providerErr: ErrProviderAuth, attempts: 0, wantReason: "provider_misconfigured"},
		{name: "terminal transcript too long", stage: "llm", providerErr: domain.ErrTranscriptTooLong, attempts: 0, wantReason: domain.TranscriptTooLongCode},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runFailedNotificationCase(t, tt.stage, tt.providerErr, tt.attempts, tt.wantReason)
		})
	}
}

func runCompletedNotificationCase(t *testing.T, summary domain.Summary, wantTitle string) {
	t.Helper()
	f := newProcFixture()
	f.results.input.Owner = notifyOwner()
	f.results.summary = &summary
	n := &fakeNotifier{}
	f.uc = NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithNotifier(n, 10*time.Second))
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusSummarized, ClaimID: 3}

	status, err := f.uc.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCompleted {
		t.Fatalf("complete = %s, %v; want completed", status, err)
	}
	if len(n.calls) != 1 || n.calls[0].event.Kind != NotifyCompleted {
		t.Fatalf("events = %v, want one completed", n.kinds())
	}
	c := n.calls[0]
	if c.event.MeetingID != 10 || c.to != notifyOwner() || c.event.Summary.Title != wantTitle {
		t.Fatalf("completed event = %+v to %+v, want meeting 10 with saved summary", c.event, c.to)
	}
}

func runFailedNotificationCase(t *testing.T, stage string, providerErr error, attempts int, wantReason string) {
	t.Helper()
	f := newProcFixture()
	f.results.input.Owner = notifyOwner()
	n := &fakeNotifier{}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1, Attempts: attempts}
	if stage == "llm" {
		job.Status = domain.StatusTranscribed
		f.results.transcript = &domain.Transcript{Text: "текст", Provider: "mock"}
		f.llm.err = providerErr
	} else {
		f.speech.submitErr = providerErr
	}
	f.uc = NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithNotifier(n, 10*time.Second),
		WithSpeechPolling(speechTestClock{now: time.Unix(1000, 0)}, time.Second, time.Hour),
		WithProviderRetries(domain.RetryPolicy{MaxAttempts: 2, BaseDelay: time.Second, MaxDelay: time.Minute},
			func() float64 { return 0.5 }))

	status, err := f.uc.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusFailed {
		t.Fatalf("step = %s, %v; want failed", status, err)
	}
	var failed []notifyCall
	for _, c := range n.calls {
		if c.event.Kind == NotifyFailed {
			failed = append(failed, c)
		}
	}
	if len(failed) != 1 {
		t.Fatalf("failed notifications = %d, want 1 (all events: %v)", len(failed), n.kinds())
	}
	c := failed[0]
	if c.event.MeetingID != 10 || c.to != notifyOwner() || c.event.Reason != wantReason {
		t.Fatalf("failed event = %+v to %+v, want reason %s", c.event, c.to, wantReason)
	}
}

func TestProcessJobNotificationSkips(t *testing.T) {
	t.Run("lease lost", func(t *testing.T) { runNotificationSkipCase(t, "lease_lost") })
	t.Run("rollback", func(t *testing.T) { runNotificationSkipCase(t, "rollback") })
	t.Run("deleted meeting", func(t *testing.T) { runNotificationSkipCase(t, "deleted") })
	t.Run("shutdown returns created", func(t *testing.T) { runNotificationSkipCase(t, "shutdown") })
	t.Run("postponed retry", func(t *testing.T) { runNotificationSkipCase(t, "postponed") })
}

func runNotificationSkipCase(t *testing.T, scenario string) {
	t.Helper()
	f := newProcFixture()
	f.results.input.Owner = notifyOwner()
	n := &fakeNotifier{}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 2}
	ctx := t.Context()
	options := []ProcessJobOption{WithNotifier(n, 10*time.Second)}

	switch scenario {
	case "lease_lost":
		f.speech.result = domain.Transcript{Text: "текст", Provider: "mock"}
		f.jobs.err = domain.ErrLeaseLost
	case "rollback":
		job.Status = domain.StatusSummarized
		job.ClaimID = 1
		f.results.summary = &domain.Summary{Title: "T", Text: "S", Provider: "mock"}
		f.tx.commitErr = errors.New("commit failed")
	case "deleted":
		f.results.loadErr = domain.ErrNotFound
		job.ClaimID = 1
	case "shutdown":
		causeCtx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		ctx = causeCtx
		f.speech = nil
		options = append(options,
			WithProviderRetries(domain.RetryPolicy{MaxAttempts: 5}, func() float64 { return 0.5 }))
		uc := NewProcessJob(f.jobs, f.results,
			shutdownSpeech{cancel: cancel}, shutdownLLM{cancel: cancel}, f.tx, time.Minute, time.Minute, options...)
		assertNoNotifications(ctx, t, uc, job, n, domain.StatusCreated, false)
		return
	case "postponed":
		f.speech.submitErr = ErrUnavailable
		options = append(options,
			WithSpeechPolling(speechTestClock{now: time.Unix(1000, 0)}, time.Second, time.Hour),
			WithProviderRetries(domain.RetryPolicy{MaxAttempts: 5, BaseDelay: time.Second, MaxDelay: time.Minute},
				func() float64 { return 0.5 }))
	}

	uc := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute, options...)
	wantErr := scenario != "postponed"
	assertNoNotifications(ctx, t, uc, job, n, domain.StatusCreated, wantErr)
}

func assertNoNotifications(
	ctx context.Context, t *testing.T, uc *ProcessJob, job domain.Job, n *fakeNotifier,
	wantStatus domain.JobStatus, wantErr bool,
) {
	t.Helper()
	status, err := uc.ProcessJob(ctx, job)
	if wantErr && err == nil {
		t.Fatal("expected an error from the step")
	}
	if !wantErr && (err != nil || status != wantStatus) {
		t.Fatalf("step = %s, %v; want %s without error", status, err, wantStatus)
	}
	if len(n.calls) != 0 {
		t.Fatalf("scenario must not notify, events = %v", n.kinds())
	}
}

func TestProcessJobNotificationContext(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status domain.JobStatus
		kind   NotifyKind
	}{
		{name: "started after step cancellation", status: domain.StatusProcessing, kind: NotifyStarted},
		{name: "completed after step cancellation", status: domain.StatusSummarized, kind: NotifyCompleted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runNotificationContextCase(t, tt.status, tt.kind)
		})
	}
}

func runNotificationContextCase(t *testing.T, status domain.JobStatus, kind NotifyKind) {
	t.Helper()
	const timeout = 7 * time.Second
	ctx, cancel := context.WithCancel(WithNotifyBase(t.Context(), t.Context()))
	cancel()
	f := newProcFixture()
	f.results.input.Owner = notifyOwner()
	f.speech.result = domain.Transcript{Text: "текст", Provider: "mock"}
	f.results.summary = &domain.Summary{Title: "T", Text: "S", Provider: "mock"}
	n := &fakeNotifier{}
	f.uc = NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithNotifier(n, timeout))
	job := domain.Job{ID: 1, MeetingID: 10, Status: status, ClaimID: 1}

	if _, err := f.uc.ProcessJob(ctx, job); err != nil {
		t.Fatalf("ProcessJob: %v", err)
	}
	var call *notifyCall
	for i := range n.calls {
		if n.calls[i].event.Kind == kind {
			call = &n.calls[i]
		}
	}
	if call == nil {
		t.Fatalf("no %s notification, events = %v", kind, n.kinds())
	}
	if call.err != nil {
		t.Fatalf("notify context inherited cancellation: %v", call.err)
	}
	if call.remaining <= 0 || call.remaining > timeout {
		t.Fatalf("notify deadline remaining = %v, want (0, %v]", call.remaining, timeout)
	}
}

func TestProcessJobNotificationApplicationContext(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "live application", true: "stopped application"}[canceled], func(t *testing.T) {
			base, stop := context.WithCancel(t.Context())
			defer stop()
			if canceled {
				stop()
			}
			ctx, cancelStep := context.WithCancel(WithNotifyBase(t.Context(), base))
			cancelStep()
			f := newProcFixture()
			f.results.input.Owner = notifyOwner()
			f.results.summary = &domain.Summary{Title: "T", Text: "S", Provider: "mock"}
			n := &fakeNotifier{}
			uc := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx,
				time.Minute, time.Minute, WithNotifier(n, time.Minute))
			job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusSummarized, ClaimID: 1}
			status, err := uc.ProcessJob(ctx, job)
			if err != nil || status != domain.StatusCompleted {
				t.Fatalf("ProcessJob = %s, %v; want completed", status, err)
			}
			if len(n.calls) != 1 || n.calls[0].event.Kind != NotifyCompleted {
				t.Fatalf("notifications = %v; want one completed attempt", n.kinds())
			}
			wantErr := error(nil)
			if canceled {
				wantErr = context.Canceled
			}
			if !errors.Is(n.calls[0].err, wantErr) {
				t.Fatalf("notification context error = %v; want %v", n.calls[0].err, wantErr)
			}
		})
	}
}
