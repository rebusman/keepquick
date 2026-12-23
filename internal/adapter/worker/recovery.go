package worker

import (
	"context"
	"log/slog"
	"time"
)

// Recoverer — синхронный сценарий восстановления истёкших аренд (usecase.JobQueue).
type Recoverer interface {
	RecoverJobs(ctx context.Context) (int, error)
}

// Waker — неблокирующий сигнал диспетчеру о новых задачах после коммита (порт JobSignal).
type Waker interface {
	Wake()
}

// RecoveryOptions — параметры цикла восстановления, таймаут попытки и фабрика тикеров.
type RecoveryOptions struct {
	Interval     time.Duration
	QueryTimeout time.Duration
	NewTicker    func(time.Duration) Ticker
	Logger       *slog.Logger
}

// Recovery — один цикл восстановления на экземпляр: первая попытка выполняется сразу при старте,
// дальнейшие — по одному вызову за тик интервала; вызовы последовательны и не перекрываются.
type Recovery struct {
	recoverer    Recoverer
	wake         Waker
	interval     time.Duration
	queryTimeout time.Duration
	logger       *slog.Logger
	newTicker    func(time.Duration) Ticker
}

// NewRecovery собирает цикл восстановления.
func NewRecovery(r Recoverer, wake Waker, opts RecoveryOptions) *Recovery {
	newTicker := opts.NewTicker
	if newTicker == nil {
		newTicker = defaultTicker
	}
	return &Recovery{
		recoverer: r, wake: wake,
		interval: opts.Interval, queryTimeout: opts.QueryTimeout,
		logger: opts.Logger, newTicker: newTicker,
	}
}

// Run выполняет первый проход без ожидания интервала, затем — по тику; ждёт отмены ctx и завершает
// цикл без утечек.
func (r *Recovery) Run(ctx context.Context) {
	runPeriodic(ctx, r.interval, r.newTicker, r.attempt)
}

// attempt выполняет одну попытку с собственным ограниченным контекстом.
func (r *Recovery) attempt(ctx context.Context) {
	attemptCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	released, err := r.recoverer.RecoverJobs(attemptCtx)
	if err != nil {
		if ctx.Err() == nil && r.logger != nil {
			code := attemptErrorCode(err, "recovery_attempt_failed", "recovery_attempt_timeout")
			r.logger.ErrorContext(ctx, "recovery attempt failed", "error_code", code)
		}
		return
	}
	if released <= 0 {
		return
	}
	if r.logger != nil {
		r.logger.InfoContext(ctx, "recovery released expired leases", "released", released)
	}
	r.wake.Wake()
}
