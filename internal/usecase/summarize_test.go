//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"keepquick/internal/domain"
)

// scriptedLLM — fake LLM для тестов суммаризации по частям: записывает входы вызовов,
// бюджет каждого контекста и отвечает по замыканию respond(номер вызова, вход, контекст).
type scriptedLLM struct {
	inputs  []string
	budgets []time.Duration
	respond func(call int, input string, ctx context.Context) (domain.Summary, error)
}

func (l *scriptedLLM) Summarize(ctx context.Context, text string) (domain.Summary, error) {
	if d, ok := ctx.Deadline(); ok {
		l.budgets = append(l.budgets, time.Until(d))
	} else {
		l.budgets = append(l.budgets, 0)
	}
	call := len(l.inputs)
	l.inputs = append(l.inputs, text)
	return l.respond(call, text, ctx)
}

// summary с указанием провайдера и модели для замыканий respond.
func partSummary(text string) domain.Summary {
	return domain.Summary{Text: text, Provider: "mock", Model: "mock"}
}

// chunkedProc собирает ProcessJob с делением суммаризации и политикой повторов.
func chunkedProc(f *procFixture, llm *scriptedLLM, chunk, maxCalls int) *ProcessJob {
	return NewProcessJob(f.jobs, f.results, f.speech, llm, f.tx, time.Minute, 30*time.Second,
		WithSpeechPolling(speechTestClock{now: time.Unix(100, 0)}, 5*time.Second, time.Minute),
		WithChunkedSummarization(chunk, maxCalls),
		WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 5, BaseDelay: 10 * time.Second, MaxDelay: time.Minute,
		}, func() float64 { return 0.5 }))
}

// chunkedJob подготавливает фикстуру: задача в transcribed с сохранённой транскрипцией text.
func chunkedJob(f *procFixture, text string) domain.Job {
	f.results.transcript = &domain.Transcript{Text: text, Provider: "mock", Model: "mock"}
	f.results.summary = nil
	return domain.Job{ID: 1, MeetingID: 2, ClaimID: 3, Status: domain.StatusTranscribed}
}

func TestSummarizeWithoutChunkOptionSendsWholeTranscript(t *testing.T) {
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(_ int, _ string, _ context.Context) (domain.Summary, error) {
		return domain.Summary{Title: "T", Text: "S", Provider: "mock", Model: "mock"}, nil
	}}
	p := NewProcessJob(f.jobs, f.results, f.speech, llm, f.tx, time.Minute, time.Minute,
		WithProviderRetries(domain.RetryPolicy{}, func() float64 { return 0.5 }))
	text := strings.Repeat("ab ", 100)
	input := StepInput{Transcript: &domain.Transcript{Text: text, Provider: "mock", Model: "mock"}}

	summary, err := p.summaryFor(t.Context(), input)
	if err != nil {
		t.Fatalf("summaryFor: %v", err)
	}
	if len(llm.inputs) != 1 || llm.inputs[0] != text {
		t.Fatalf("без опции ожидан один вызов с полным текстом, got %d вызовов", len(llm.inputs))
	}
	if summary.Provider != "mock" {
		t.Fatalf("provider = %q, want mock", summary.Provider)
	}
}

func TestSummarizeShortTranscriptSingleCall(t *testing.T) {
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(_ int, _ string, _ context.Context) (domain.Summary, error) {
		return domain.Summary{Title: "Короткая", Text: "S", Provider: "mock", Model: "mock"}, nil
	}}
	p := chunkedProc(f, llm, 30, 16)
	job := chunkedJob(f, "короткая транскрипция")

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("short transcript = %s, %v; want summarized", status, err)
	}
	if len(llm.inputs) != 1 || llm.inputs[0] != "короткая транскрипция" {
		t.Fatalf("не длиннее лимита — ровно один вызов с полным текстом, got %q", llm.inputs)
	}
	if f.results.summary == nil || f.results.summary.Title != "Короткая" {
		t.Fatalf("summary not saved: %+v", f.results.summary)
	}
}

func TestSummarizeEmptyTranscriptNoCallsWithChunking(t *testing.T) {
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(_ int, _ string, _ context.Context) (domain.Summary, error) {
		t.Fatal("LLM must not be called for an empty transcript")
		return domain.Summary{}, nil
	}}
	p := chunkedProc(f, llm, 30, 16)
	job := chunkedJob(f, "")

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("empty transcript = %s, %v; want summarized", status, err)
	}
	if len(llm.inputs) != 0 {
		t.Fatalf("LLM calls = %d, want 0", len(llm.inputs))
	}
	if f.results.summary == nil || f.results.summary.Text != domain.NoSpeechText {
		t.Fatalf("want no-speech summary, got %+v", f.results.summary)
	}
}

func TestSummarizeLongTranscriptByPartsAndFold(t *testing.T) {
	f := newProcFixture()
	final := domain.Summary{Title: "Итог", Text: "финал", Provider: "mock", Model: "mock"}
	llm := &scriptedLLM{respond: func(call int, _ string, _ context.Context) (domain.Summary, error) {
		switch {
		case call < 3:
			return partSummary("вжж"), nil
		case call < 5:
			return partSummary("ок"), nil
		case call == 5:
			return final, nil
		default:
			t.Fatalf("unexpected LLM call %d", call)
			return domain.Summary{}, nil
		}
	}}
	p := chunkedProc(f, llm, 30, 16)
	text := strings.Repeat("ab ", 24)
	job := chunkedJob(f, text)

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("long transcript = %s, %v; want summarized", status, err)
	}

	if len(llm.inputs) != 6 {
		t.Fatalf("LLM calls = %d, want 3 parts + 2 fold parts + 1 final", len(llm.inputs))
	}
	if got := strings.Join(llm.inputs[0:3], ""); got != text {
		t.Fatalf("конкатенация частей изменила текст: %q", got)
	}
	for i, part := range llm.inputs[0:3] {
		if part == "" || len([]rune(part)) > 30 {
			t.Fatalf("часть %d некорректна: %q", i, part)
		}
	}
	fold := strings.Join(llm.inputs[3:5], "")
	for _, want := range []string{"Часть 1", "Часть 2", "Часть 3", "вжж"} {
		if !strings.Contains(fold, want) {
			t.Fatalf("свёртка не содержит %q: %q", want, fold)
		}
	}
	if !strings.Contains(llm.inputs[5], "Часть 1") || !strings.Contains(llm.inputs[5], "ок") {
		t.Fatalf("итоговый вызов не по выжимкам частей: %q", llm.inputs[5])
	}
	if f.results.summary == nil || f.results.summary.Title != "Итог" ||
		f.results.summary.Provider != "mock" || f.results.summary.Model != "mock" {
		t.Fatalf("итоговая выжимка не сохранена из последнего вызова: %+v", f.results.summary)
	}
	if !f.tx.ran {
		t.Fatal("save and transition must run inside one transaction")
	}
}

func TestSummarizeCallLimitExceededIsTerminal(t *testing.T) {
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(_ int, _ string, _ context.Context) (domain.Summary, error) {
		t.Fatal("лимит вызовов обязан отсекать лишние вызовы до их начала")
		return domain.Summary{}, nil
	}}
	p := chunkedProc(f, llm, 10, 3)
	job := chunkedJob(f, strings.Repeat("ab ", 40))

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusFailed {
		t.Fatalf("over-limit transcript = %s, %v; want failed", status, err)
	}
	if len(llm.inputs) != 0 {
		t.Fatalf("выполнены лишние вызовы LLM: %q", llm.inputs)
	}
	if len(f.jobs.transitions) != 1 || f.jobs.transitions[0] != domain.StatusFailed {
		t.Fatalf("хотится один переход transcribed → failed, got %v", f.jobs.transitions)
	}
	opts := f.jobs.opts[0]
	if opts.ErrorCode != "transcript_too_long" || opts.NextRunAt != nil || opts.AttemptsDelta != 1 {
		t.Fatalf("терминальная ошибка без повтора: %+v", opts)
	}
	if f.results.summary != nil {
		t.Fatal("выжимка не должна сохраняться при превышении лимита")
	}
}

func TestSummarizeNonShrinkingFoldIsTerminal(t *testing.T) {
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(_ int, input string, _ context.Context) (domain.Summary, error) {
		return partSummary(input), nil
	}}
	p := chunkedProc(f, llm, 30, 16)
	job := chunkedJob(f, strings.Repeat("ab ", 24))

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusFailed {
		t.Fatalf("non-shrinking fold = %s, %v; want failed", status, err)
	}
	if len(llm.inputs) != 3 {
		t.Fatalf("после частей не должно быть вызовов свёртки, got %d", len(llm.inputs))
	}
	if f.jobs.opts[0].ErrorCode != "transcript_too_long" {
		t.Fatalf("error code = %q, want transcript_too_long", f.jobs.opts[0].ErrorCode)
	}
}

func TestSummarizeFailuresOnPartsAndFold(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failAt  int
		wantErr error
	}{
		{"временная ошибка на второй части", 1, ErrUnavailable},
		{"невалидный ответ на части", 1, ErrInvalidResponse},
		{"невалидный ответ на свёртке", 3, ErrInvalidResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode := "provider_unavailable"
			if errors.Is(tc.wantErr, ErrInvalidResponse) {
				wantCode = "provider_invalid_response"
			}
			runPartFailureCase(t, tc.failAt, tc.wantErr, wantCode)
		})
	}
}

// runPartFailureCase роняет вызов LLM с номером failAt и проверяет откат шага к повтору очередью.
func runPartFailureCase(t *testing.T, failAt int, failure error, wantCode string) {
	t.Helper()
	f := newProcFixture()
	llm := &scriptedLLM{respond: func(call int, _ string, _ context.Context) (domain.Summary, error) {
		if call == failAt {
			return domain.Summary{}, failure
		}
		return partSummary("вжж"), nil
	}}
	p := chunkedProc(f, llm, 30, 16)
	job := chunkedJob(f, strings.Repeat("ab ", 24))

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated {
		t.Fatalf("step = %s, %v; want created (retry by queue)", status, err)
	}
	if f.results.summary != nil {
		t.Fatal("частичные выжимки не сохраняются между попытками")
	}
	opts := f.jobs.opts[0]
	if opts.AttemptsDelta != 1 || opts.NextRunAt == nil {
		t.Fatalf("повтор по общей политике очереди: %+v", opts)
	}
	if opts.ErrorCode != wantCode {
		t.Fatalf("error code = %q, want %q", opts.ErrorCode, wantCode)
	}
}

func TestSummarizeRetryStartsFromFirstPart(t *testing.T) {
	f := newProcFixture()
	final := domain.Summary{Title: "Итог", Text: "финал", Provider: "mock", Model: "mock"}
	llm := &scriptedLLM{respond: func(call int, _ string, _ context.Context) (domain.Summary, error) {
		switch {
		case call == 1:
			return domain.Summary{}, ErrUnavailable
		case call < 5:
			return partSummary("вжж"), nil
		case call < 7:
			return partSummary("ок"), nil
		case call == 7:
			return final, nil
		default:
			t.Fatalf("unexpected LLM call %d", call)
			return domain.Summary{}, nil
		}
	}}
	p := chunkedProc(f, llm, 30, 16)
	text := strings.Repeat("ab ", 24)
	job := chunkedJob(f, text)

	status, err := p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusCreated {
		t.Fatalf("первая попытка = %s, %v; want created", status, err)
	}
	if f.results.summary != nil {
		t.Fatal("выжимка не сохраняется при сбое части")
	}

	job.Attempts++
	job.ClaimID++
	status, err = p.ProcessJob(t.Context(), job)
	if err != nil || status != domain.StatusSummarized {
		t.Fatalf("повтор = %s, %v; want summarized", status, err)
	}
	if len(llm.inputs) != 8 {
		t.Fatalf("вызовов LLM = %d, want 2 сбойной + 6 повторной", len(llm.inputs))
	}
	if llm.inputs[2] != llm.inputs[0] {
		t.Fatalf("повтор должен начинаться с первой части: %q vs %q", llm.inputs[2], llm.inputs[0])
	}
	if got := strings.Join(llm.inputs[2:5], ""); got != text {
		t.Fatalf("повтор обрабатывает весь текст с начала: %q", got)
	}
	if f.results.summary == nil || f.results.summary.Title != "Итог" {
		t.Fatalf("итог не сохранён после повтора: %+v", f.results.summary)
	}
}

func TestSummarizeEachCallGetsOwnTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProcFixture()
		final := domain.Summary{Title: "Итог", Text: "финал", Provider: "mock", Model: "mock"}
		llm := &scriptedLLM{respond: func(call int, _ string, _ context.Context) (domain.Summary, error) {
			time.Sleep(time.Second)
			switch {
			case call < 3:
				return partSummary("вжж"), nil
			case call < 5:
				return partSummary("ок"), nil
			default:
				return final, nil
			}
		}}
		p := chunkedProc(f, llm, 30, 16)
		job := chunkedJob(f, strings.Repeat("ab ", 24))

		status, err := p.ProcessJob(t.Context(), job)
		if err != nil || status != domain.StatusSummarized {
			t.Fatalf("step = %s, %v; want summarized", status, err)
		}
		if len(llm.budgets) != 6 {
			t.Fatalf("бюджетов = %d, want 6", len(llm.budgets))
		}
		for i, budget := range llm.budgets {
			if budget <= 0 || budget > 30*time.Second {
				t.Fatalf("бюджет вызова %d = %v, want в пределах (0, 30s]", i, budget)
			}
		}
	})
}

func TestSummarizeCallTimeoutRetriesByQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProcFixture()
		llm := &scriptedLLM{respond: func(_ int, _ string, ctx context.Context) (domain.Summary, error) {
			time.Sleep(35 * time.Second)
			return domain.Summary{}, fmt.Errorf("mock llm: %w", ctx.Err())
		}}
		p := chunkedProc(f, llm, 30, 16)
		job := chunkedJob(f, strings.Repeat("ab ", 24))

		status, err := p.ProcessJob(t.Context(), job)
		if err != nil || status != domain.StatusCreated {
			t.Fatalf("timeout вызова = %s, %v; want created (retry by queue)", status, err)
		}
		opts := f.jobs.opts[0]
		if opts.ErrorCode != "timeout" || opts.NextRunAt == nil {
			t.Fatalf("таймаут обрабатывается общей политикой: %+v", opts)
		}
		if f.results.summary != nil {
			t.Fatal("результат просроченного вызова не сохраняется")
		}
	})
}

// midPartsRun — результат шага суммаризации, прерванного отменой во время второй части.
type midPartsRun struct {
	f      *procFixture
	tx     *shutdownTx
	job    domain.Job
	status domain.JobStatus
	err    error
}

// runCancelMidParts отменяет контекст с причиной cause во время вызова LLM второй части.
func runCancelMidParts(t *testing.T, cause error) midPartsRun {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	f := newProcFixture()
	tx := &shutdownTx{t: t}
	llm := &scriptedLLM{respond: func(call int, _ string, _ context.Context) (domain.Summary, error) {
		if call == 1 {
			cancel(cause)
			return domain.Summary{}, ctx.Err()
		}
		return partSummary("вжж"), nil
	}}
	p := NewProcessJob(f.jobs, f.results, f.speech, llm, tx, time.Minute, time.Minute,
		WithProviderRetries(domain.RetryPolicy{}, func() float64 {
			t.Fatal("отмена не должна считать backoff")
			return 0
		}),
		WithChunkedSummarization(30, 16))
	job := domain.Job{ID: 1, MeetingID: 2, ClaimID: 3, Attempts: 2, Status: domain.StatusTranscribed}
	f.results.transcript = &domain.Transcript{Text: strings.Repeat("ab ", 24), Provider: "mock"}

	status, err := p.ProcessJob(ctx, job)
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("provider did not cancel the step")
	}
	return midPartsRun{f: f, tx: tx, job: job, status: status, err: err}
}

func TestSummarizeShutdownMidPartsPreservesAttempts(t *testing.T) {
	r := runCancelMidParts(t, nil)
	if r.err != nil || r.status != domain.StatusCreated || r.tx.calls != 1 || len(r.f.jobs.transitions) != 1 {
		t.Fatalf("остановка = %s, %v; tx=%d transitions=%v", r.status, r.err, r.tx.calls, r.f.jobs.transitions)
	}
	if r.f.jobs.opts[0] != (TransitionOpts{}) {
		t.Fatalf("остановка сохраняет attempts без ошибки провайдера: %+v", r.f.jobs.opts[0])
	}
}

func TestSummarizeLeaseLostMidPartsKeepsErrLeaseLost(t *testing.T) {
	r := runCancelMidParts(t, domain.ErrLeaseLost)
	if !errors.Is(r.err, domain.ErrLeaseLost) || r.status != r.job.Status ||
		r.tx.calls != 0 || len(r.f.jobs.opts) != 0 {
		t.Fatalf("потеря аренды: status=%s err=%v tx=%d opts=%v", r.status, r.err, r.tx.calls, r.f.jobs.opts)
	}
}
