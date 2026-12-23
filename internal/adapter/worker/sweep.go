package worker

import (
	"context"
	"log/slog"
	"time"
)

// OrphanSweeper — один проход сверки осиротевших файлов (usecase.OrphanSweep).
type OrphanSweeper interface {
	Sweep(ctx context.Context) (int64, error)
}

// SweepOptions — параметры цикла сверки и фабрика тикеров.
type SweepOptions struct {
	Interval  time.Duration
	NewTicker func(time.Duration) Ticker
	Logger    *slog.Logger
}

// SweepWorker — один цикл сверки осиротевших файлов на экземпляр приложения.
type SweepWorker struct {
	sweeper   OrphanSweeper
	interval  time.Duration
	newTicker func(time.Duration) Ticker
	logger    *slog.Logger
}

// NewSweepWorker собирает цикл сверки осиротевших файлов.
func NewSweepWorker(s OrphanSweeper, opts SweepOptions) *SweepWorker {
	return &SweepWorker{
		sweeper: s, interval: opts.Interval, newTicker: tickerFactory(opts.NewTicker), logger: opts.Logger,
	}
}

// Run выполняет проход при старте и по тику, ждёт отмены ctx и завершает цикл без утечек.
func (w *SweepWorker) Run(ctx context.Context) {
	w.sweep(ctx)
	t := w.newTicker(w.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
		w.sweep(ctx)
	}
}

// sweep не роняет процесс: ошибка логируется безопасным кодом, следующий проход повторит сверку.
func (w *SweepWorker) sweep(ctx context.Context) {
	count, err := w.sweeper.Sweep(ctx)
	if w.logger == nil || ctx.Err() != nil {
		return
	}
	if err != nil {
		w.logger.ErrorContext(
			ctx,
			"orphan file sweep failed",
			"error_code",
			attemptErrorCode(err, "sweep_failed", "sweep_timeout"),
			"removed",
			count,
		)
		return
	}
	w.logger.DebugContext(ctx, "orphan file sweep finished", "removed", count)
}
