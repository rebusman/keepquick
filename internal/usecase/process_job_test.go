//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type procResultRepo struct {
	input      StepInput
	loadErr    error
	transcript *domain.Transcript
	summary    *domain.Summary
	saveErr    error
}

func (f *procResultRepo) LoadForStep(_ context.Context, _ int64) (StepInput, error) {
	if f.loadErr != nil {
		return StepInput{}, f.loadErr
	}
	in := f.input
	if f.transcript != nil {
		in.Transcript = f.transcript
	}
	if f.summary != nil {
		in.SummarySaved = true
		in.Summary = f.summary
	}
	return in, nil
}

func (f *procResultRepo) SaveTranscript(_ context.Context, _ int64, t domain.Transcript) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	f.transcript = &t
	return nil
}

func (f *procResultRepo) SaveSummary(_ context.Context, _ int64, s domain.Summary) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	f.summary = &s
	return nil
}

type procSpeech struct {
	op        SpeechOperation
	submitErr error
	result    domain.Transcript
	resultErr error
	submits   int
}

func (f *procSpeech) Submit(_ context.Context, _ domain.AudioRef) (SpeechOperation, error) {
	f.submits++
	return f.op, f.submitErr
}

func (f *procSpeech) Result(_ context.Context, _ string) (domain.Transcript, error) {
	return f.result, f.resultErr
}

type procLLM struct {
	summary domain.Summary
	err     error
	calls   int
}

func (f *procLLM) Summarize(_ context.Context, _ string) (domain.Summary, error) {
	f.calls++
	return f.summary, f.err
}

type procJobRepo struct {
	transitions []domain.JobStatus
	opts        []TransitionOpts
	err         error
}

func (f *procJobRepo) Create(_ context.Context, _ int64, _ int64) (domain.Job, error) {
	return domain.Job{}, nil
}

func (f *procJobRepo) Claim(_ context.Context, _ int, _ time.Duration) ([]domain.Job, error) {
	return nil, nil
}

func (f *procJobRepo) Extend(_ context.Context, _ int64, _ int64, _ time.Duration) error {
	return nil
}

func (f *procJobRepo) Transition(
	_ context.Context, _ int64, _ int64, _, to domain.JobStatus, opts TransitionOpts,
) error {
	f.opts = append(f.opts, opts)
	if f.err != nil {
		return f.err
	}
	f.transitions = append(f.transitions, to)
	return nil
}

func (f *procJobRepo) Requeue(_ context.Context, _ int64, _ int64) (domain.JobStatus, error) {
	return domain.StatusCreated, nil
}

func (f *procJobRepo) ReleaseExpired(_ context.Context, _ domain.RecoveryPolicy) (Released, error) {
	return Released{}, nil
}

type procFixture struct {
	results *procResultRepo
	speech  *procSpeech
	llm     *procLLM
	jobs    *procJobRepo
	tx      *fakeTxManager
	uc      *ProcessJob
}

func newProcFixture() *procFixture {
	f := &procFixture{
		results: &procResultRepo{},
		speech:  &procSpeech{op: SpeechOperation{ID: "op-1", Completed: true}},
		llm:     &procLLM{summary: domain.Summary{Title: "T", Text: "S", Provider: "mock", Model: "mock"}},
		jobs:    &procJobRepo{},
		tx:      &fakeTxManager{},
	}
	f.uc = NewProcessJob(f.jobs, f.results, f.speech, f.llm, f.tx, time.Minute, time.Minute)
	return f
}

func TestProcessJobFullPath(t *testing.T) {
	f := newProcFixture()
	f.speech.result = domain.Transcript{Text: "Обсудили релиз.", Provider: "mock", Model: "mock"}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	status, err := f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusTranscribed {
		t.Fatalf("step 1 = %s, %v; want transcribed", status, err)
	}
	if f.results.transcript == nil || f.results.transcript.Text != "Обсудили релиз." {
		t.Fatalf("transcript not saved: %+v", f.results.transcript)
	}

	job.Status = status
	status, err = f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("step 2 = %s, %v; want summarized", status, err)
	}
	if f.results.summary == nil || f.results.summary.Provider != "mock" {
		t.Fatalf("summary not saved with provider: %+v", f.results.summary)
	}

	job.Status = status
	status, err = f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusCompleted {
		t.Fatalf("step 3 = %s, %v; want completed", status, err)
	}

	want := []domain.JobStatus{domain.StatusTranscribed, domain.StatusSummarized, domain.StatusCompleted}
	if len(f.jobs.transitions) != 3 {
		t.Fatalf("transitions = %v, want 3", f.jobs.transitions)
	}
	for i, w := range want {
		if f.jobs.transitions[i] != w {
			t.Fatalf("transition %d = %s, want %s", i, f.jobs.transitions[i], w)
		}
	}
}

func TestProcessJobTransitionErrorRollsBack(t *testing.T) {
	f := newProcFixture()
	f.speech.result = domain.Transcript{Text: "text", Provider: "mock"}
	f.jobs.err = errors.New("transition failed")
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	if _, err := f.uc.ProcessJob(context.Background(), job); err == nil {
		t.Fatal("expected error from failed transition")
	}
	if !f.tx.ran {
		t.Fatal("save and transition must run inside one transaction")
	}
}

func TestProcessJobRejectedSummaryIsNotSaved(t *testing.T) {
	f := newProcFixture()
	f.results.transcript = &domain.Transcript{Text: "Обсудили релиз."}
	f.llm.err = domain.ErrInvalidSummary
	job := domain.Job{ID: 1, MeetingID: 2, ClaimID: 3, Status: domain.StatusTranscribed}

	status, err := f.uc.ProcessJob(t.Context(), job)
	if !errors.Is(err, domain.ErrInvalidSummary) {
		t.Fatalf("ProcessJob() error = %v, want ErrInvalidSummary", err)
	}
	if status != job.Status || f.results.summary != nil || len(f.jobs.opts) != 0 {
		t.Fatalf("invalid summary changed the job: status=%s summary=%+v transitions=%v",
			status, f.results.summary, f.jobs.opts)
	}
}

func TestProcessJobEmptyTranscriptNoLLM(t *testing.T) {
	f := newProcFixture()
	f.speech.result = domain.Transcript{Text: "", Provider: "mock"}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	status, err := f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusTranscribed {
		t.Fatalf("recognize empty = %s, %v", status, err)
	}
	job.Status = status
	status, err = f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("summarize empty = %s, %v", status, err)
	}
	if f.llm.calls != 0 {
		t.Fatalf("LLM must not be called for empty transcript, calls=%d", f.llm.calls)
	}
	if f.results.summary == nil || f.results.summary.Text != domain.NoSpeechText {
		t.Fatalf("summary = %+v, want «Речь не распознана»", f.results.summary)
	}
}

func TestProcessJobResumeSavedEmptyTranscript(t *testing.T) {
	f := newProcFixture()
	f.results.input = StepInput{Transcript: &domain.Transcript{Text: ""}}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusTranscribed, ClaimID: 1}

	status, err := f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("resume = %s, %v", status, err)
	}
	if f.speech.submits != 0 || f.llm.calls != 0 {
		t.Fatalf("neither speech nor LLM may run: submits=%d llm=%d", f.speech.submits, f.llm.calls)
	}
	if f.results.summary.Text != domain.NoSpeechText {
		t.Fatalf("summary = %q, want no-speech", f.results.summary.Text)
	}
}

// Проверки шага с сохранённой транскрипцией и шага суммаризации без сохранённой выжимки
// остаются в TestRetryResumesSummarizationWithoutRecognition (retry_cycle_test.go).
func TestProcessJobSkipsSummarizationWhenSummarySaved(t *testing.T) {
	f := newProcFixture()
	saved := domain.Summary{Title: "Сохранённая", Text: "Сохранённая", Provider: "mock"}
	f.results.transcript = &domain.Transcript{Text: "транскрипция", Provider: "mock"}
	f.results.summary = &saved
	f.llm.summary = domain.Summary{Title: "Перезапись", Text: "Перезапись", Provider: "mock"}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusTranscribed, ClaimID: 1}

	status, err := f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("step = %s, %v; want summarized", status, err)
	}
	if f.llm.calls != 0 {
		t.Fatalf("saved summary must not be regenerated, llm calls=%d", f.llm.calls)
	}
	if f.results.summary == nil || f.results.summary.Title != saved.Title {
		t.Fatalf("saved summary must not be rewritten: %+v", f.results.summary)
	}

	job.Status = status
	status, err = f.uc.ProcessJob(context.Background(), job)
	if err != nil || status != domain.StatusCompleted {
		t.Fatalf("completion = %s, %v; want completed", status, err)
	}
	want := []domain.JobStatus{domain.StatusSummarized, domain.StatusCompleted}
	if len(f.jobs.transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", f.jobs.transitions, want)
	}
	for i, w := range want {
		if f.jobs.transitions[i] != w {
			t.Fatalf("transition %d = %s, want %s", i, f.jobs.transitions[i], w)
		}
	}
}

func TestProcessJobDeletedMeeting(t *testing.T) {
	f := newProcFixture()
	f.results.loadErr = domain.ErrNotFound
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	if _, err := f.uc.ProcessJob(context.Background(), job); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if f.results.transcript != nil || f.results.summary != nil {
		t.Fatal("no result may be saved for a deleted meeting")
	}
}

func TestProcessJobLeaseLostNoAttempt(t *testing.T) {
	f := newProcFixture()
	f.speech.result = domain.Transcript{Text: "text", Provider: "mock"}
	f.jobs.err = domain.ErrLeaseLost
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	if _, err := f.uc.ProcessJob(context.Background(), job); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("err = %v, want ErrLeaseLost", err)
	}
	for _, o := range f.jobs.opts {
		if o.AttemptsDelta != 0 {
			t.Fatalf("lease loss must not consume an attempt, delta=%d", o.AttemptsDelta)
		}
	}
}

// заглушка итерации 04.
func TestProcessJobPendingOperationUnsupported(t *testing.T) {
	f := newProcFixture()
	f.speech.op = SpeechOperation{ID: "op-1", Completed: false}
	job := domain.Job{ID: 1, MeetingID: 10, Status: domain.StatusProcessing, ClaimID: 1}

	if _, err := f.uc.ProcessJob(context.Background(), job); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if f.speech.submits != 1 {
		t.Fatalf("must not re-Submit, submits=%d", f.speech.submits)
	}
	if f.results.transcript != nil {
		t.Fatal("no result may be saved for a pending operation")
	}
}

func (f *procJobRepo) Stats(context.Context) (QueueStats, error) { return QueueStats{}, nil }
