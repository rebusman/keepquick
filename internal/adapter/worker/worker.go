// Package worker — пул горутин фоновой обработки: диспетчер, пул и heartbeat.
// Бизнес-правила живут в usecase; здесь только конкурентность, каналы и таймеры.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// heartbeatDivisor задаёт период продления аренды как долю срока аренды.
const heartbeatDivisor = 3
const stepComplete = "complete"

// Queue — сценарии очереди, вызываемые воркером (usecase.JobQueue).
type Queue interface {
	ClaimJobs(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error)
	ExtendLease(ctx context.Context, id int64, claimID int64, lease time.Duration) error
}

// Processor — пошаговая обработка задачи (usecase.ProcessJob).
type Processor interface {
	ProcessJob(ctx context.Context, job domain.Job) (domain.JobStatus, error)
}

// Ticker — локальный тикер воркера; фабрика подменяется в тестах.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// Options — параметры пула и фабрика тикеров.
type Options struct {
	Now          func() time.Time
	Logger       *slog.Logger
	Metrics      Metrics
	Count        int
	PollInterval time.Duration
	Lease        time.Duration
	StepTimeout  time.Duration
	NewTicker    func(time.Duration) Ticker
}

// Worker захватывает задачи в пределах свободных мест и обрабатывает их фиксированным пулом.
type Worker struct {
	now       func() time.Time
	logger    *slog.Logger
	metrics   Metrics
	lastTick  atomic.Pointer[time.Time]
	queue     Queue
	processor Processor
	n         int
	poll      time.Duration
	lease     time.Duration
	step      time.Duration
	newTicker func(time.Duration) Ticker

	jobs   chan domain.Job
	wakeup chan struct{}
	free   chan struct{}
	wg     sync.WaitGroup
}

// New собирает воркер; Count задаёт число горутин пула и ёмкость канала задач.
func New(q Queue, p Processor, opts Options) *Worker {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	newTicker := opts.NewTicker
	if newTicker == nil {
		newTicker = defaultTicker
	}
	free := make(chan struct{}, opts.Count)
	for range opts.Count {
		free <- struct{}{}
	}
	return &Worker{
		now: now, logger: opts.Logger, metrics: opts.Metrics,
		queue: q, processor: p,
		n: opts.Count, poll: opts.PollInterval, lease: opts.Lease, step: opts.StepTimeout,
		newTicker: newTicker,
		jobs:      make(chan domain.Job, opts.Count),
		wakeup:    make(chan struct{}, 1),
		free:      free,
	}
}

// Metrics — наблюдатель активности воркера без привязки к реестру метрик.
type Metrics interface {
	WorkerBusy(delta int)
	StepFinished(step string, d time.Duration)
	JobFinished(result string)
}

// LastTick возвращает нулевое время, пока диспетчер не запущен.
func (w *Worker) LastTick() time.Time {
	if tick := w.lastTick.Load(); tick != nil {
		return *tick
	}
	return time.Time{}
}

func (w *Worker) tick() {
	now := w.now()
	w.lastTick.Store(&now)
}

// Wake сообщает диспетчеру о новой задаче после коммита; неблокирующий сигнал.
func (w *Worker) Wake() {
	select {
	case w.wakeup <- struct{}{}:
	default:
	}
}

// Run запускает диспетчер и пул, ждёт отмены ctx и останавливает все горутины без утечек.
func (w *Worker) Run(ctx context.Context) {
	for range w.n {
		w.wg.Add(1)
		go w.workerLoop(ctx)
	}
	dispatchDone := make(chan struct{})
	go func() {
		defer close(dispatchDone)
		w.dispatch(ctx)
	}()
	<-ctx.Done()
	<-dispatchDone
	close(w.jobs)
	w.wg.Wait()
}

func (w *Worker) workerLoop(ctx context.Context) {
	defer w.wg.Done()
	ctx = usecase.WithNotifyBase(ctx, ctx)
	for j := range w.jobs {
		w.process(ctx, j)
		w.free <- struct{}{}
	}
}

// process ведёт задачу шагами до completed/failed; heartbeat продлевает аренду и отменяет шаг при её утрате.
func (w *Worker) process(ctx context.Context, j domain.Job) {
	ctx = usecase.WithLogAttrs(ctx, slog.String("component", "worker"),
		slog.Int64("job_id", j.ID), slog.Int64("meeting_id", j.MeetingID), slog.Int("attempt", j.Attempts))
	if w.metrics != nil {
		w.metrics.WorkerBusy(1)
		defer w.metrics.WorkerBusy(-1)
	}
	jobCtx, cancelCause := context.WithCancelCause(ctx)
	hbDone := w.startHeartbeat(jobCtx, j, cancelCause)
	defer func() {
		cancelCause(nil)
		<-hbDone
	}()
	for {
		stepCtx, stepCancel := context.WithTimeout(jobCtx, w.step)
		started := w.now()
		status, err := w.processor.ProcessJob(stepCtx, j)
		duration := w.now().Sub(started)
		stepCancel()
		if w.metrics != nil {
			w.metrics.StepFinished(stepName(j.Status), duration)
			if err == nil && (status == domain.StatusCompleted || status == domain.StatusFailed) {
				w.metrics.JobFinished(string(status))
			}
		}
		if w.logger != nil {
			w.logger.InfoContext(jobCtx, "job step finished", "status", j.Status,
				"next_status", status, "duration_ms", duration.Milliseconds())
		}
		if err != nil {
			return
		}
		if status == domain.StatusCompleted || status == domain.StatusFailed || status == domain.StatusCreated {
			return
		}
		j.Status = status
	}
}

func (w *Worker) startHeartbeat(ctx context.Context, j domain.Job, cancel context.CancelCauseFunc) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := w.newTicker(w.lease / heartbeatDivisor)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C():
				err := w.queue.ExtendLease(ctx, j.ID, j.ClaimID, w.lease)
				if errors.Is(err, domain.ErrLeaseLost) {
					cancel(domain.ErrLeaseLost)
					return
				}
				if err != nil {
					return
				}
			}
		}
	}()
	return done
}

func (w *Worker) dispatch(ctx context.Context) {
	t := w.newTicker(w.poll)
	defer t.Stop()
	for {
		w.tick()
		select {
		case <-ctx.Done():
			return
		case <-w.wakeup:
		case <-t.C():
		}
		w.claimAndSend(ctx)
		w.tick()
	}
}

// claimAndSend захватывает не больше свободных мест и возвращает неиспользованные места.
func (w *Worker) claimAndSend(ctx context.Context) {
	acquired := 0
drain:
	for {
		select {
		case <-w.free:
			acquired++
		default:
			break drain
		}
	}
	if acquired == 0 {
		return
	}
	jobs, err := w.queue.ClaimJobs(ctx, acquired, w.lease)
	if err != nil {
		if w.logger != nil {
			w.logger.WarnContext(ctx, "job claim failed", "component", "worker",
				"error_code", attemptErrorCode(err, "claim_failed", "claim_timeout"))
		}
		w.returnSlots(acquired)
		return
	}
	for _, j := range jobs {
		select {
		case w.jobs <- j:
		case <-ctx.Done():
			w.returnSlots(acquired - len(jobs))
			return
		}
	}
	w.returnSlots(acquired - len(jobs))
}

func stepName(status domain.JobStatus) string {
	if status == domain.StatusProcessing {
		return "recognize"
	}
	if status == domain.StatusTranscribed {
		return "summarize"
	}
	return stepComplete
}

func (w *Worker) returnSlots(n int) {
	for range n {
		w.free <- struct{}{}
	}
}

type realTicker struct{ t *time.Ticker }

// C возвращает канал тикера.
func (r realTicker) C() <-chan time.Time { return r.t.C }

// Stop останавливает тикер.
func (r realTicker) Stop() { r.t.Stop() }

func defaultTicker(d time.Duration) Ticker { return realTicker{t: time.NewTicker(d)} }
