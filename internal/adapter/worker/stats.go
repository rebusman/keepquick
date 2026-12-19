package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"keepquick/internal/usecase"
)

// StatsSource — синхронный сценарий статистики очереди.
type StatsSource interface {
	QueueStats(ctx context.Context) (usecase.QueueStats, error)
}

// StatsSink — приёмник успешных снимков очереди.
type StatsSink interface {
	SetQueue(stats usecase.QueueStats)
}

// StatsOptions — параметры цикла статистики и бюджета запроса.
type StatsOptions struct {
	Interval     time.Duration
	QueryTimeout time.Duration
	NewTicker    func(time.Duration) Ticker
	Logger       *slog.Logger
}

// Stats — цикл обновления метрик очереди до отмены.
type Stats struct {
	source StatsSource
	sink   StatsSink
	opts   StatsOptions
}

// NewStats собирает цикл статистики, которым владеет composition root.
func NewStats(source StatsSource, sink StatsSink, opts StatsOptions) *Stats {
	if opts.NewTicker == nil {
		opts.NewTicker = defaultTicker
	}
	return &Stats{source: source, sink: sink, opts: opts}
}

// Run работает до отмены, сохраняя последний успешный снимок при ошибках.
func (s *Stats) Run(ctx context.Context) {
	runPeriodic(ctx, s.opts.Interval, s.opts.NewTicker, s.attempt)
}

func (s *Stats) attempt(ctx context.Context) {
	query, cancel := context.WithTimeout(ctx, s.opts.QueryTimeout)
	defer cancel()
	stats, err := s.source.QueueStats(query)
	if err != nil {
		if s.opts.Logger != nil && ctx.Err() == nil {
			s.opts.Logger.ErrorContext(ctx, "queue stats failed",
				"error_code", attemptErrorCode(err, "queue_stats_failed", "queue_stats_timeout"))
		}
		return
	}
	s.sink.SetQueue(stats)
}

// attemptErrorCode переводит неудачный запрос очереди в безопасный код лога: истёкший бюджет
// запроса (context.DeadlineExceeded, включая обёрнутые ошибки) получает код timeout, остальное —
// общий код; сырые ошибки драйвера не раскрываются.
func attemptErrorCode(err error, failed, timeout string) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return timeout
	}
	return failed
}

func runPeriodic(
	ctx context.Context,
	interval time.Duration,
	factory func(time.Duration) Ticker,
	attempt func(context.Context),
) {
	if ctx.Err() != nil {
		return
	}
	attempt(ctx)
	t := factory(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if ctx.Err() == nil {
				attempt(ctx)
			}
		}
	}
}
