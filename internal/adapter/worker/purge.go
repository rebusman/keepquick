package worker

import (
	"context"
	"log/slog"
	"time"
)

// ProcessedEventsPurger — один проход очистки реестра обработанных событий (usecase.ProcessedEventsPurge).
type ProcessedEventsPurger interface {
	Purge(ctx context.Context) (int64, error)
}

// PurgeOptions — параметры цикла очистки реестра и фабрика тикеров.
type PurgeOptions struct {
	Interval  time.Duration
	NewTicker func(time.Duration) Ticker
	Logger    *slog.Logger
}

// PurgeWorker — один цикл очистки реестра на экземпляр приложения.
type PurgeWorker struct {
	purger    ProcessedEventsPurger
	interval  time.Duration
	newTicker func(time.Duration) Ticker
	logger    *slog.Logger
}

// NewPurgeWorker собирает цикл очистки реестра.
func NewPurgeWorker(p ProcessedEventsPurger, opts PurgeOptions) *PurgeWorker {
	newTicker := tickerFactory(opts.NewTicker)
	return &PurgeWorker{purger: p, interval: opts.Interval, newTicker: newTicker, logger: opts.Logger}
}

// Run очищает реестр при старте и по тику, ждёт отмены ctx и завершает цикл без утечек.
func (w *PurgeWorker) Run(ctx context.Context) {
	w.purge(ctx)
	t := w.newTicker(w.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		w.purge(ctx)
	}
}

// purge не роняет процесс: ошибка логируется с безопасным кодом, следующий проход повторит очистку.
func (w *PurgeWorker) purge(ctx context.Context) {
	count, err := w.purger.Purge(ctx)
	if w.logger == nil || ctx.Err() != nil {
		return
	}
	if err != nil {
		w.logger.ErrorContext(
			ctx,
			"processed events purge failed",
			"error_code",
			attemptErrorCode(err, "purge_failed", "purge_timeout"),
		)
	} else {
		w.logger.DebugContext(ctx, "processed events purged", "count", count)
	}
}
