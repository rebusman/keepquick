package metrics

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type observation struct {
	metrics  *Metrics
	logger   *slog.Logger
	client   string
	provider string
}

func (o observation) finish(ctx context.Context, operation string, started time.Time, err error) {
	result := "ok"
	if err != nil {
		result, _ = usecase.ProviderErrorCode(err)
		if result == "" {
			result = "provider_error"
		}
		if errors.Is(err, context.Canceled) {
			result = "canceled"
		}
	}
	o.metrics.providers.WithLabelValues(o.client, o.provider, result).Inc()
	if o.logger != nil {
		o.logger.InfoContext(ctx, "provider call", "client", o.client, "provider", o.provider,
			"operation", operation, "duration_ms", time.Since(started).Milliseconds(), "result", result)
	}
}

type speech struct {
	inner usecase.SpeechRecognizer
	obs   observation
}

type asyncSpeech struct {
	*speech

	async usecase.AsyncSpeechRecognizer
}

// Speech оборачивает распознаватель, сохраняя его необязательную асинхронную возможность.
func (m *Metrics) Speech(
	inner usecase.SpeechRecognizer,
	provider string,
	logger *slog.Logger,
) usecase.SpeechRecognizer {
	s := &speech{inner: inner, obs: observation{metrics: m, logger: logger, client: "speech", provider: provider}}
	if async, ok := inner.(usecase.AsyncSpeechRecognizer); ok {
		return &asyncSpeech{speech: s, async: async}
	}
	return s
}

// Submit отправляет файл на распознавание и фиксирует вызов.
func (s *speech) Submit(ctx context.Context, audio domain.AudioRef) (usecase.SpeechOperation, error) {
	started := time.Now()
	op, err := s.inner.Submit(ctx, audio)
	s.obs.finish(ctx, "submit", started, err)
	return op, err //nolint:wrapcheck // Прозрачный декоратор сохраняет контракт ошибок провайдера.
}

// Result получает результат распознавания и фиксирует вызов.
func (s *speech) Result(ctx context.Context, id string) (domain.Transcript, error) {
	started := time.Now()
	result, err := s.inner.Result(ctx, id)
	s.obs.finish(ctx, "result", started, err)
	return result, err //nolint:wrapcheck // Прозрачный декоратор сохраняет контракт ошибок провайдера.
}

// Status проверяет завершение асинхронной операции и фиксирует вызов.
func (s *asyncSpeech) Status(ctx context.Context, id string) (bool, error) {
	started := time.Now()
	result, err := s.async.Status(ctx, id)
	s.obs.finish(ctx, "status", started, err)
	return result, err //nolint:wrapcheck // Прозрачный декоратор сохраняет контракт ошибок провайдера.
}

// LLMClient — контракт клиента, объединяющий суммаризацию и ответы без изменения портов usecase.
type LLMClient interface {
	usecase.LLM
	usecase.Answerer
}

type llm struct {
	inner LLMClient
	obs   observation
}

// LLM наблюдает за вызовами выбранного провайдера языковой модели.
func (m *Metrics) LLM(inner LLMClient, provider string, logger *slog.Logger) LLMClient {
	return &llm{inner: inner, obs: observation{metrics: m, logger: logger, client: "llm", provider: provider}}
}

// Summarize строит выжимку и фиксирует вызов.
func (l *llm) Summarize(ctx context.Context, text string) (domain.Summary, error) {
	started := time.Now()
	summary, err := l.inner.Summarize(ctx, text)
	l.obs.finish(ctx, "summarize", started, err)
	return summary, err //nolint:wrapcheck // Прозрачный декоратор сохраняет контракт ошибок провайдера.
}

// Answer отвечает на вопрос и фиксирует вызов.
func (l *llm) Answer(ctx context.Context, question string, docs []usecase.ContextDoc) (string, error) {
	started := time.Now()
	answer, err := l.inner.Answer(ctx, question, docs)
	l.obs.finish(ctx, "answer", started, err)
	return answer, err //nolint:wrapcheck // Прозрачный декоратор сохраняет контракт ошибок провайдера.
}
