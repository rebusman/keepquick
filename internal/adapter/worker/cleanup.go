package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"keepquick/internal/usecase"
)

// errCleanupPanic — паника попытки очистки, приведённая к ошибке; значение паники не логируется,
// так как может содержать путь или ключ файла.
var errCleanupPanic = errors.New("cleanup attempt panicked")

// CleanupProcessor — синхронный сценарий очистки одного задания (usecase.Cleanup).
type CleanupProcessor interface {
	ProcessCleanup(ctx context.Context) (bool, error)
}

// CleanupOptions — параметры цикла очистки и фабрика тикеров.
type CleanupOptions struct {
	PollInterval time.Duration
	NewTicker    func(time.Duration) Ticker
	Logger       *slog.Logger
}

// CleanupWorker — один цикл очистки на экземпляр приложения: параллелизм ограничен последовательной
// обработкой заданий, несколько экземпляров делят очередь через захват.
type CleanupWorker struct {
	processor CleanupProcessor
	poll      time.Duration
	newTicker func(time.Duration) Ticker
	logger    *slog.Logger
	wg        sync.WaitGroup
}

// NewCleanupWorker собирает цикл очистки.
func NewCleanupWorker(p CleanupProcessor, opts CleanupOptions) *CleanupWorker {
	newTicker := opts.NewTicker
	if newTicker == nil {
		newTicker = defaultTicker
	}
	return &CleanupWorker{processor: p, poll: opts.PollInterval, newTicker: newTicker, logger: opts.Logger}
}

// Run подбирает задания при старте и по тику, ждёт отмены ctx и завершает цикл без утечек.
func (w *CleanupWorker) Run(ctx context.Context) {
	w.wg.Go(func() { w.loop(ctx) })
	<-ctx.Done()
	w.wg.Wait()
}

func (w *CleanupWorker) loop(ctx context.Context) {
	w.drain(ctx)
	t := w.newTicker(w.poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		w.drain(ctx)
	}
}

// drain обрабатывает готовые задания по одному, пока очередь не пуста или ctx не отменён.
func (w *CleanupWorker) drain(ctx context.Context) {
	for ctx.Err() == nil {
		processed, err := w.attempt(ctx)
		if err != nil && w.logger != nil {
			code := "cleanup_attempt_failed"
			var attrs []any
			if cleanupErr, ok := errors.AsType[*usecase.CleanupError](err); ok {
				code = cleanupErr.Code
				if cleanupErr.JobID != 0 {
					attrs = append(attrs, "job_id", cleanupErr.JobID, "meeting_id", cleanupErr.MeetingID)
				}
			} else if errors.Is(err, errCleanupPanic) {
				code = "cleanup_panic"
			}
			attrs = append(attrs, "error_code", code)
			w.logger.ErrorContext(ctx, "cleanup attempt failed", attrs...)
		}
		if !processed {
			return
		}
	}
}

// attempt выполняет одну попытку; паника сценария или файлового хранилища не валит
//
//nolint:nonamedreturns // именованные результаты — единственный способ задать значения из deferred recover
func (w *CleanupWorker) attempt(ctx context.Context) (processed bool, err error) {
	defer func() {
		if recover() != nil {
			processed, err = false, errCleanupPanic
		}
	}()
	processed, err = w.processor.ProcessCleanup(ctx)
	if err != nil {
		err = fmt.Errorf("cleanup attempt: %w", err)
	}
	return processed, err
}
