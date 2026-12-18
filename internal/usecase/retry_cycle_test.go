//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"testing"
	"time"

	"keepquick/internal/domain"
)

func TestRetryCycleAfterExhaustedBudget(t *testing.T) {
	for _, tc := range []struct {
		name        string
		limit       int
		providerErr error
		wantStatus  domain.JobStatus
		wantDelay   time.Duration
	}{
		{"лимит 1 исчерпан первой ошибкой", 1, ErrUnavailable, domain.StatusFailed, 0},
		{"ошибка конфигурации без повтора", 3, ErrProviderConfig, domain.StatusFailed, 0},
		{"лимит больше 1 ждёт повтор", 3, ErrUnavailable, domain.StatusCreated, 10 * time.Second},
		{"Retry-After важнее начального backoff", 3, RateLimitError{Delay: 40 * time.Second}, domain.StatusCreated, 40 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeJobRepo{requeueStatus: domain.StatusCreated}
			signal := &fakeJobSignal{}
			retry := NewRetryMeeting(repo, &fakeTxManager{}, signal)
			status, err := retry.RetryMeeting(t.Context(), 7, 42)
			if err != nil || status != domain.StatusCreated || signal.wakes != 1 {
				t.Fatalf("retry: %s %v, wakes=%d", status, err, signal.wakes)
			}

			status, opts := firstFailureAfterReset(t, tc.limit, tc.providerErr)
			if status != tc.wantStatus {
				t.Fatalf("first failure: %s, want %s", status, tc.wantStatus)
			}
			if opts.AttemptsDelta != 1 || opts.ErrorCode == "" {
				t.Fatalf("первая ошибка должна записать попытку 1 и код: %+v", opts)
			}
			if tc.wantDelay > 0 {
				want := time.Unix(100, 0).Add(tc.wantDelay)
				if opts.NextRunAt == nil || !opts.NextRunAt.Equal(want) {
					t.Fatalf("next run=%v, want начальный backoff %s", opts.NextRunAt, tc.wantDelay)
				}
			}
		})
	}
}

func firstFailureAfterReset(t *testing.T, limit int, providerErr error) (domain.JobStatus, TransitionOpts) {
	t.Helper()
	f := newProcFixture()
	f.speech.submitErr = providerErr
	clock := speechTestClock{now: time.Unix(100, 0)}
	p := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute,
		WithSpeechPolling(clock, 5*time.Second, time.Minute),
		WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: limit, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
		}, func() float64 { return 0.5 }))
	job := domain.Job{ID: 1, MeetingID: 1, ClaimID: 1, Status: domain.StatusProcessing, Attempts: 0}
	status, err := p.ProcessJob(t.Context(), job)
	if err != nil {
		t.Fatalf("first failure: %v", err)
	}
	return status, f.jobs.opts[0]
}

// Первый шаг: сохранённая транскрипция даёт статус transcribed без повторного распознавания;
// второй шаг: ровно один вызов LLM, выжимка сохранена с провайдером из ответа.
func TestRetryResumesSummarizationWithoutRecognition(t *testing.T) {
	repo := &fakeJobRepo{requeueStatus: domain.StatusCreated}
	signal := &fakeJobSignal{}
	retry := NewRetryMeeting(repo, &fakeTxManager{}, signal)
	if _, err := retry.RetryMeeting(t.Context(), 7, 42); err != nil {
		t.Fatalf("retry: %v", err)
	}

	f := newProcFixture()
	f.results.transcript = &domain.Transcript{Text: "сохранённая транскрипция", Provider: "mock"}
	f.speech.submitErr = ErrUnavailable
	p := NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute)
	job := domain.Job{ID: 1, MeetingID: 1, ClaimID: 1, Status: domain.StatusProcessing, Attempts: 0}

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusTranscribed {
		t.Fatalf("saved transcript step: %s %v", status, err)
	}
	if f.speech.submits != 0 {
		t.Fatalf("распознавание повторено: submits=%d", f.speech.submits)
	}

	job.Status = status
	status, err = p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("summarize step: %s %v", status, err)
	}
	if f.speech.submits != 0 || f.llm.calls != 1 {
		t.Fatalf("повтор должен выполнять только суммаризацию: submits=%d llm=%d", f.speech.submits, f.llm.calls)
	}
	if f.results.summary == nil {
		t.Fatal("выжимка не сохранена")
	}
	if f.results.summary.Provider != "mock" {
		t.Fatalf("выжимка сохранена с провайдером %q, want mock", f.results.summary.Provider)
	}
}
