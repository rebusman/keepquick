package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"keepquick/internal/domain"
)

// noSpeechProvider помечает выжимку записи без речи: её строит система, а не LLM.
const noSpeechProvider = "system"

// ProcessJob выполняет один шаг пайплайна обработки захваченной задачи.
type ProcessJob struct {
	logger        *slog.Logger
	logClock      Clock
	jobs          JobRepository
	results       ResultRepository
	speech        SpeechRecognizer
	llm           LLM
	tx            TxManager
	speechTimeout time.Duration
	llmTimeout    time.Duration
	pollInterval  time.Duration
	speechMaxWait time.Duration
	chunkChars    int
	maxLLMCalls   int
	clock         Clock
	retry         *domain.RetryPolicy
	jitter        func() float64
	notify        notifySender
}

// NewProcessJob собирает сценарий пошаговой обработки.
func NewProcessJob(
	jobs JobRepository,
	results ResultRepository,
	speech SpeechRecognizer,
	llm LLM,
	tx TxManager,
	speechTimeout, llmTimeout time.Duration,
	options ...ProcessJobOption,
) *ProcessJob {
	p := &ProcessJob{
		jobs: jobs, results: results, speech: speech, llm: llm, tx: tx,
		speechTimeout: speechTimeout, llmTimeout: llmTimeout,
	}
	for _, option := range options {
		option(p)
	}
	return p
}

// ProcessJob выполняет шаг по текущему статусу и сохранённым данным, возвращает новый статус.
func (p *ProcessJob) ProcessJob(ctx context.Context, job domain.Job) (domain.JobStatus, error) {
	ctx = WithLogAttrs(
		ctx,
		slog.String("component", "process_job"),
		slog.Int64("job_id", job.ID),
		slog.Int64(
			"meeting_id",
			job.MeetingID,
		),
		slog.Int("attempt", job.Attempts),
		slog.String("status", string(job.Status)),
	)
	input, err := p.results.LoadForStep(ctx, job.MeetingID)
	if err != nil {
		if p.logger != nil {
			p.logger.ErrorContext(ctx, "job input failed", "error_code", processErrorCode(err, "database_failed"))
		}
		return job.Status, fmt.Errorf("load step input: %w", err)
	}
	ctx = WithLogAttrs(ctx, slog.Int64("user_id", input.Owner.ID))
	if job.Status == domain.StatusProcessing && job.ClaimID == 1 {
		p.notify.send(ctx, input.Owner, NotifyEvent{Kind: NotifyStarted, MeetingID: job.MeetingID})
	}
	var started time.Time
	if p.logger != nil {
		started = p.logClock.Now()
	}
	status, err := p.runStep(ctx, job, input)
	if p.logger != nil {
		duration := p.logClock.Now().Sub(started)
		if err != nil {
			p.logger.ErrorContext(ctx, "job step failed", "error_code", processErrorCode(err, "job_step_failed"),
				"duration_ms", duration.Milliseconds())
		} else {
			p.logger.InfoContext(ctx, "job status changed", "next_status", status,
				"duration_ms", duration.Milliseconds())
			if status == domain.StatusFailed {
				p.logger.ErrorContext(ctx, "job failed", "error_code", "job_failed")
			}
		}
	}
	return status, err
}

// WithProcessLogger включает безопасные события и корреляцию; логгеру нужен Clock.
func WithProcessLogger(logger *slog.Logger, clock Clock) ProcessJobOption {
	return func(p *ProcessJob) {
		p.logger = logger
		p.logClock = clock
	}
}

func processErrorCode(err error, fallback string) string {
	if code, _ := ProviderErrorCode(err); code != "" {
		return code
	}
	switch {
	case errors.Is(err, domain.ErrLeaseLost):
		return "lease_lost"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, domain.ErrNotFound):
		return "not_found"
	case errors.Is(err, domain.ErrInvalidTransition):
		return "invalid_transition"
	default:
		return fallback
	}
}

func (p *ProcessJob) runStep(ctx context.Context, job domain.Job, input StepInput) (domain.JobStatus, error) {
	switch job.Status {
	case domain.StatusProcessing:
		return p.recognize(ctx, job, input)
	case domain.StatusTranscribed:
		return p.summarize(ctx, job, input)
	case domain.StatusSummarized:
		return p.complete(ctx, job)
	case domain.StatusCreated, domain.StatusCompleted, domain.StatusFailed:
		return job.Status, fmt.Errorf("%w: unexpected status %s", domain.ErrInvalidTransition, job.Status)
	default:
		return job.Status, fmt.Errorf("%w: unknown status %s", domain.ErrInvalidTransition, job.Status)
	}
}

// recognize распознаёт речь и сохраняет транскрипцию; при сохранённой транскрипции распознавание не повторяется.
func (p *ProcessJob) recognize(ctx context.Context, job domain.Job, input StepInput) (domain.JobStatus, error) {
	if input.Transcript != nil {
		if err := p.transition(ctx, job, domain.StatusProcessing, domain.StatusTranscribed); err != nil {
			return job.Status, err
		}
		return domain.StatusTranscribed, nil
	}
	if job.SpeechOperationID != "" {
		return p.pollSpeech(ctx, job)
	}
	var started time.Time
	if p.clock != nil {
		started = p.clock.Now()
	}
	callCtx, cancel := context.WithTimeout(ctx, p.speechTimeout)
	defer cancel()
	op, err := p.speech.Submit(callCtx, input.Audio)
	if err != nil {
		return p.providerFailure(ctx, job, fmt.Errorf("submit speech: %w", err), false)
	}
	if !op.Completed {
		if _, asyncErr := p.asyncSpeech(); asyncErr != nil {
			return p.providerFailure(ctx, job, asyncErr, false)
		}
		deadline := started.Add(p.speechMaxWait)
		if !p.clock.Now().Before(deadline) {
			return p.finishSpeech(ctx, job, "timeout")
		}
		return p.deferSpeech(ctx, job, TransitionOpts{
			SpeechPair: SpeechPairSet, SpeechOperationID: op.ID, SpeechDeadlineAt: deadline,
		}, deadline)
	}
	tr, err := p.speech.Result(callCtx, op.ID)
	if err != nil {
		return p.providerFailure(ctx, job, fmt.Errorf("speech result: %w", err), false)
	}
	if err = p.saveTranscript(ctx, job, tr); err != nil {
		return job.Status, err
	}
	return domain.StatusTranscribed, nil
}

func (p *ProcessJob) saveTranscript(ctx context.Context, job domain.Job, tr domain.Transcript) error {
	err := p.tx.WithinTx(ctx, func(ctx context.Context) error {
		if saveErr := p.results.SaveTranscript(ctx, job.MeetingID, tr); saveErr != nil {
			return fmt.Errorf("save transcript: %w", saveErr)
		}
		return p.jobs.Transition(ctx, job.ID, job.ClaimID, domain.StatusProcessing, domain.StatusTranscribed,
			TransitionOpts{SpeechPair: SpeechPairClear})
	})
	if err != nil {
		return fmt.Errorf("commit transcript: %w", err)
	}
	return nil
}

// WithChunkedSummarization задаёт деление длинной транскрипции на части по chunkChars рун и лимит
// maxCalls вызовов LLM за один шаг суммаризации.
func WithChunkedSummarization(chunkChars, maxCalls int) ProcessJobOption {
	return func(p *ProcessJob) {
		p.chunkChars = chunkChars
		p.maxLLMCalls = maxCalls
	}
}

// summarize строит выжимку; пустая транскрипция даёт выжимку «Речь не распознана» без вызова LLM.
func (p *ProcessJob) summarize(ctx context.Context, job domain.Job, input StepInput) (domain.JobStatus, error) {
	if input.SummarySaved {
		if err := p.transition(ctx, job, domain.StatusTranscribed, domain.StatusSummarized); err != nil {
			return job.Status, err
		}
		return domain.StatusSummarized, nil
	}
	summary, err := p.summaryFor(ctx, input)
	if err != nil {
		return p.providerFailure(ctx, job, err, false)
	}
	err = p.tx.WithinTx(ctx, func(ctx context.Context) error {
		if saveErr := p.results.SaveSummary(ctx, job.MeetingID, summary); saveErr != nil {
			return fmt.Errorf("save summary: %w", saveErr)
		}
		return p.transition(ctx, job, domain.StatusTranscribed, domain.StatusSummarized)
	})
	if err != nil {
		return job.Status, fmt.Errorf("commit summary: %w", err)
	}
	return domain.StatusSummarized, nil
}

// summaryFor строит выжимку по сохранённой транскрипции.
func (p *ProcessJob) summaryFor(ctx context.Context, input StepInput) (domain.Summary, error) {
	if input.Transcript != nil && input.Transcript.Text == "" {
		s, err := domain.NewSummary(domain.Summary{
			Title: domain.NoSpeechText, Text: domain.NoSpeechText, Provider: noSpeechProvider,
		})
		if err != nil {
			return domain.Summary{}, fmt.Errorf("no-speech summary: %w", err)
		}
		return s, nil
	}
	text := ""
	if input.Transcript != nil {
		text = input.Transcript.Text
	}
	if p.chunkChars <= 0 || p.maxLLMCalls <= 0 || text == "" {
		return p.callSummarize(ctx, text)
	}
	return p.summarizeLevels(ctx, text, 0)
}

// summarizeLevels строит выжимку уровнями: деление текста на части, последовательные вызовы для
// частей и одна свёртка по выжимкам частей; при необходимости уровень повторяется, пока текст
// сокращается. calls — уже выполненные вызовы шага.
func (p *ProcessJob) summarizeLevels(ctx context.Context, text string, calls int) (domain.Summary, error) {
	parts := domain.SplitTranscript(text, p.chunkChars)
	if len(parts) == 1 {
		return p.callSummarize(ctx, parts[0])
	}
	if calls+len(parts)+1 > p.maxLLMCalls {
		return domain.Summary{}, fmt.Errorf("summarize parts: %w", domain.ErrTranscriptTooLong)
	}
	summaries := make([]domain.Summary, 0, len(parts))
	for i, part := range parts {
		s, err := p.callSummarize(ctx, part)
		if err != nil {
			return domain.Summary{}, fmt.Errorf("part %d of %d: %w", i+1, len(parts), err)
		}
		summaries = append(summaries, s)
	}
	combined := renderPartSummaries(summaries)
	if len([]rune(combined)) >= len([]rune(text)) {
		return domain.Summary{}, fmt.Errorf("summarize fold: %w", domain.ErrTranscriptTooLong)
	}
	return p.summarizeLevels(ctx, combined, calls+len(parts))
}

// callSummarize выполняет один вызов LLM с собственным таймаутом llmTimeout.
func (p *ProcessJob) callSummarize(ctx context.Context, text string) (domain.Summary, error) {
	callCtx, cancel := context.WithTimeout(ctx, p.llmTimeout)
	defer cancel()
	s, err := p.llm.Summarize(callCtx, text)
	if err != nil {
		return domain.Summary{}, fmt.Errorf("summarize: %w", err)
	}
	return s, nil
}

// renderPartSummaries собирает текст свёртки из выжимок частей: номер части, заголовок, текст и
// списки в порядке частей.
func renderPartSummaries(summaries []domain.Summary) string {
	var b strings.Builder
	for i, s := range summaries {
		fmt.Fprintf(&b, partLabelFormat, i+1, s.Title, s.Text)
		writeLabeled(&b, keyPointLabel, s.KeyPoints)
		writeLabeled(&b, decisionLabel, s.Decisions)
		writeLabeled(&b, actionItemLabel, s.ActionItems)
	}
	return b.String()
}

// Метки текста свёртки: вход модели, а не сообщение пользователю.
const (
	partLabelFormat = "Часть %d. %s\n%s\n"
	keyPointLabel   = "Пункт"
	decisionLabel   = "Решение"
	actionItemLabel = "Задача"
)

// writeLabeled добавляет в текст свёртки строки "метка: значение" для каждого элемента списка.
func writeLabeled(b *strings.Builder, label string, items []string) {
	for _, item := range items {
		fmt.Fprintf(b, "%s: %s\n", label, item)
	}
}

// complete завершает задачу переходом summarized → completed.
func (p *ProcessJob) complete(ctx context.Context, job domain.Job) (domain.JobStatus, error) {
	err := p.tx.WithinTx(ctx, func(ctx context.Context) error {
		return p.transition(ctx, job, domain.StatusSummarized, domain.StatusCompleted)
	})
	if err != nil {
		return job.Status, fmt.Errorf("commit completion: %w", err)
	}
	p.notifyFinal(ctx, job, NotifyEvent{Kind: NotifyCompleted, MeetingID: job.MeetingID})
	return domain.StatusCompleted, nil
}

// notifyFinal отправляет итоговое уведомление после подтверждённого коммита.
func (p *ProcessJob) notifyFinal(ctx context.Context, job domain.Job, event NotifyEvent) {
	if p.notify.notifier == nil {
		return
	}
	nctx, cancel := p.notify.context(ctx)
	defer cancel()
	input, err := p.results.LoadForStep(nctx, job.MeetingID)
	if err != nil {
		if p.logger != nil {
			p.logger.WarnContext(nctx, "notification skipped", "event", string(event.Kind),
				"error_code", processErrorCode(err, "notify_input_failed"))
		}
		return
	}
	if event.Kind == NotifyCompleted && input.Summary != nil {
		event.Summary = *input.Summary
	}
	p.notify.notifier.Notify(nctx, input.Owner, event)
}

func (p *ProcessJob) transition(ctx context.Context, job domain.Job, from, to domain.JobStatus) error {
	if err := p.jobs.Transition(ctx, job.ID, job.ClaimID, from, to, TransitionOpts{}); err != nil {
		return fmt.Errorf("transition %s → %s: %w", from, to, err)
	}
	return nil
}
