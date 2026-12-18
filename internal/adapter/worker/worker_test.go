package worker_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type fakeTicker struct{ ch chan time.Time }

func newFakeTicker() *fakeTicker { return &fakeTicker{ch: make(chan time.Time, 1)} }

func (f *fakeTicker) C() <-chan time.Time { return f.ch }
func (f *fakeTicker) Stop()               {}
func (f *fakeTicker) tick()               { f.ch <- time.Now() }

type tickerControl struct {
	mu      sync.Mutex
	byDur   map[time.Duration]*fakeTicker
	created chan time.Duration
}

func newTickerControl() *tickerControl {
	return &tickerControl{
		byDur:   make(map[time.Duration]*fakeTicker),
		created: make(chan time.Duration, 16),
	}
}

func (c *tickerControl) factory(d time.Duration) worker.Ticker {
	c.mu.Lock()
	t := newFakeTicker()
	c.byDur[d] = t
	c.mu.Unlock()
	select {
	case c.created <- d:
	default:
	}
	return t
}

func (c *tickerControl) get(d time.Duration) *fakeTicker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byDur[d]
}

func (c *tickerControl) waitCreated(t *testing.T, d time.Duration) *fakeTicker {
	t.Helper()
	for {
		select {
		case got := <-c.created:
			if got == d {
				return c.get(d)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("ticker %v not created", d)
			return nil
		}
	}
}

type fakeQueue struct {
	mu           sync.Mutex
	extendErr    error
	claimSignal  chan int
	extendSignal chan int64
}

func newFakeQueue() *fakeQueue {
	return &fakeQueue{claimSignal: make(chan int, 16), extendSignal: make(chan int64, 16)}
}

func (q *fakeQueue) ClaimJobs(_ context.Context, limit int, _ time.Duration) ([]domain.Job, error) {
	select {
	case q.claimSignal <- limit:
	default:
	}
	jobs := make([]domain.Job, 0, limit)
	for i := range limit {
		jobs = append(
			jobs,
			domain.Job{ID: int64(i + 1), MeetingID: int64(i + 1), Status: domain.StatusProcessing, ClaimID: 1},
		)
	}
	return jobs, nil
}

func (q *fakeQueue) ExtendLease(_ context.Context, id int64, _ int64, _ time.Duration) error {
	select {
	case q.extendSignal <- id:
	default:
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.extendErr
}

func (q *fakeQueue) setExtendErr(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.extendErr = err
}

type fakeClock struct {
	mu   sync.Mutex
	now  time.Time
	step time.Duration
}

func newFakeClock(start time.Time) *fakeClock { return &fakeClock{now: start} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) advance() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(c.step)
}

type fakeProcessor struct {
	entered  chan domain.Job
	returned chan struct{}
	release  chan struct{}
	status   domain.JobStatus
	err      error
}

func newFakeProcessor() *fakeProcessor {
	return &fakeProcessor{
		entered:  make(chan domain.Job, 16),
		returned: make(chan struct{}, 16),
		release:  make(chan struct{}),
		status:   domain.StatusCompleted,
	}
}

func (p *fakeProcessor) ProcessJob(ctx context.Context, j domain.Job) (domain.JobStatus, error) {
	select {
	case p.entered <- j:
	default:
	}
	defer func() {
		select {
		case p.returned <- struct{}{}:
		default:
		}
	}()
	if p.release != nil {
		select {
		case <-p.release:
		case <-ctx.Done():
			return j.Status, ctx.Err()
		}
	}
	return p.status, p.err
}

type runningWorker struct {
	w      *worker.Worker
	cancel context.CancelFunc
	done   <-chan struct{}
}

func startWorker(t *testing.T, q worker.Queue, p worker.Processor, opts worker.Options) runningWorker {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := worker.New(q, p, opts)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	r := runningWorker{w: w, cancel: cancel, done: done}
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return r
}

func waitSignal[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

func TestDispatcherWakeClaimsBounded(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	p := newFakeProcessor()
	p.release = nil
	ctrl := newTickerControl()
	const n = 2
	r := startWorker(t, q, p, worker.Options{
		Count: n, PollInterval: 2 * time.Second, Lease: 3 * time.Second, StepTimeout: time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	limit := waitSignal(t, q.claimSignal, "dispatcher did not claim after wake")
	if limit > n {
		t.Fatalf("claim limit %d exceeds worker count %d", limit, n)
	}
	waitSignal(t, p.entered, "processor did not receive job")
}

func TestDispatcherDoesNotClaimBeyondFreeSlots(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	p := newFakeProcessor()
	ctrl := newTickerControl()
	const n = 1
	r := startWorker(t, q, p, worker.Options{
		Count: n, PollInterval: 2 * time.Second, Lease: 3 * time.Second, StepTimeout: time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	waitSignal(t, q.claimSignal, "first claim expected")
	waitSignal(t, p.entered, "processor should hold the job")

	r.w.Wake()
	select {
	case limit := <-q.claimSignal:
		t.Fatalf("claimed with limit %d while no free slots", limit)
	case <-time.After(100 * time.Millisecond):
	}
	close(p.release)
}

func TestHeartbeatExtendsAndCancelsOnLeaseLost(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	q.extendErr = domain.ErrLeaseLost
	p := newFakeProcessor()
	ctrl := newTickerControl()
	const lease = 3 * time.Second
	r := startWorker(t, q, p, worker.Options{
		Count: 1, PollInterval: 2 * time.Second, Lease: lease, StepTimeout: 5 * time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	waitSignal(t, q.claimSignal, "first claim expected")
	waitSignal(t, p.entered, "processor should start the step")
	hb := ctrl.waitCreated(t, lease/3)
	hb.tick()
	waitSignal(t, q.extendSignal, "heartbeat did not extend lease")

	waitSignal(t, p.returned, "lease-lost must cancel the step")
	close(p.release)
}

func TestHeartbeatRetriesTransientError(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	q.setExtendErr(errors.New("database is starting up"))
	p := newFakeProcessor()
	ctrl := newTickerControl()
	const lease = 3 * time.Second
	r := startWorker(t, q, p, worker.Options{
		Count: 1, PollInterval: 2 * time.Second, Lease: lease, StepTimeout: 5 * time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	waitSignal(t, q.claimSignal, "first claim expected")
	waitSignal(t, p.entered, "processor should start the step")
	hb := ctrl.waitCreated(t, lease/3)

	hb.tick()
	waitSignal(t, q.extendSignal, "heartbeat did not attempt the first extension")
	select {
	case <-p.returned:
		t.Fatal("transient extend error must not cancel the step")
	case <-time.After(100 * time.Millisecond):
	}

	q.setExtendErr(nil)
	hb.tick()
	waitSignal(t, q.extendSignal, "heartbeat did not retry the extension")

	close(p.release)
	waitSignal(t, p.returned, "step must continue after a successful retry")
}

func TestHeartbeatCancelsStepOnLeaseExpiry(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	q.setExtendErr(errors.New("database is down"))
	p := newFakeProcessor()
	ctrl := newTickerControl()
	clock := newFakeClock(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC))
	clock.step = time.Second
	const lease = 3 * time.Second
	r := startWorker(t, q, p, worker.Options{
		Count: 1, PollInterval: 2 * time.Second, Lease: lease, StepTimeout: time.Minute,
		NewTicker: ctrl.factory, Now: clock.Now,
	})

	r.w.Wake()
	waitSignal(t, q.claimSignal, "first claim expected")
	waitSignal(t, p.entered, "processor should start the step")
	hb := ctrl.waitCreated(t, lease/3)

	hb.tick()
	waitSignal(t, q.extendSignal, "heartbeat did not attempt the first extension")
	select {
	case <-p.returned:
		t.Fatal("extend error before lease expiry must not cancel the step")
	case <-time.After(100 * time.Millisecond):
	}

	for range 4 {
		clock.advance()
	}
	hb.tick()

	waitSignal(t, p.returned, "expired lease must cancel the step")
}

func TestShutdownNoLeaks(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	p := newFakeProcessor()
	ctrl := newTickerControl()
	r := startWorker(t, q, p, worker.Options{
		Count: 3, PollInterval: 2 * time.Second, Lease: 3 * time.Second, StepTimeout: time.Second,
		NewTicker: ctrl.factory,
	})
	r.w.Wake()
	waitSignal(t, p.entered, "processor should receive a job")
	close(p.release)
	r.cancel()
	<-r.done
}

// notifyQueue выдаёт готовые задачи по одной на захват, имитируя очередь с двумя задачами.
type notifyQueue struct {
	mu   sync.Mutex
	jobs []domain.Job
}

func (q *notifyQueue) ClaimJobs(_ context.Context, limit int, _ time.Duration) ([]domain.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := min(limit, len(q.jobs))
	out := q.jobs[:n]
	q.jobs = q.jobs[n:]
	return out, nil
}

func (q *notifyQueue) ExtendLease(context.Context, int64, int64, time.Duration) error { return nil }

type notifyJobRepo struct {
	usecase.JobRepository

	transitions chan int64
}

func (j *notifyJobRepo) Transition(
	_ context.Context, id, _ int64, _, _ domain.JobStatus, _ usecase.TransitionOpts,
) error {
	j.transitions <- id
	return nil
}

type notifyResultRepo struct {
	usecase.ResultRepository
}

func (r *notifyResultRepo) LoadForStep(context.Context, int64) (usecase.StepInput, error) {
	return usecase.StepInput{
		Owner:        domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "100"},
		SummarySaved: true,
		Summary:      &domain.Summary{Title: "T", Text: "S", Provider: "mock"},
	}, nil
}

type notifyTx struct{}

func (notifyTx) WithinTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

// hangNotifier имитирует зависшую платформу: отправка возвращается только по отмене контекста.
type hangNotifier struct {
	entered  chan struct{}
	errs     chan error
	contexts chan context.Context
	pass     int
}

func (n *hangNotifier) Notify(ctx context.Context, _ domain.User, _ usecase.NotifyEvent) {
	if n.contexts != nil {
		n.contexts <- ctx
	}
	n.entered <- struct{}{}
	if n.pass > 0 {
		n.pass--
		return
	}
	<-ctx.Done()
	n.errs <- ctx.Err()
}

func TestWorkerFreesSlotAfterNotificationTimeout(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	const notifyTimeout = 50 * time.Millisecond
	queue := &notifyQueue{jobs: []domain.Job{
		{ID: 1, MeetingID: 1, Status: domain.StatusSummarized, ClaimID: 3},
		{ID: 2, MeetingID: 2, Status: domain.StatusSummarized, ClaimID: 3},
	}}
	jobs := &notifyJobRepo{transitions: make(chan int64, 4)}
	n := &hangNotifier{entered: make(chan struct{}, 4), errs: make(chan error, 4)}
	process := usecase.NewProcessJob(jobs, &notifyResultRepo{}, nil, nil, notifyTx{},
		time.Second, time.Second, usecase.WithNotifier(n, notifyTimeout))
	ctrl := newTickerControl()
	r := startWorker(t, queue, process, worker.Options{
		Count: 1, PollInterval: time.Hour, Lease: 3 * time.Second, StepTimeout: 5 * time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	waitSignal(t, n.entered, "first notification was not attempted")
	if err := waitSignal(t, n.errs, "first notification did not finish"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first notification err = %v, want DeadlineExceeded", err)
	}
	if id := waitSignal(t, jobs.transitions, "first job did not commit completion"); id != 1 {
		t.Fatalf("first transition id = %d, want 1", id)
	}

	poll := ctrl.get(time.Hour)
	emergency := time.After(3 * time.Second)
	for processed := false; !processed; {
		select {
		case poll.ch <- time.Time{}:
		case id := <-jobs.transitions:
			if id != 2 {
				t.Fatalf("second transition id = %d, want 2", id)
			}
			processed = true
		case <-emergency:
			t.Fatal("worker did not process the next task after the hung send")
		}
	}
	waitSignal(t, n.entered, "second notification was not attempted")
	if err := waitSignal(t, n.errs, "second notification did not finish"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second notification err = %v, want DeadlineExceeded", err)
	}
}

func TestWorkerNotificationYieldsToShutdown(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	queue := &notifyQueue{jobs: []domain.Job{
		{ID: 1, MeetingID: 1, Status: domain.StatusSummarized, ClaimID: 3},
	}}
	jobs := &notifyJobRepo{transitions: make(chan int64, 4)}
	n := &hangNotifier{entered: make(chan struct{}, 4), errs: make(chan error, 4)}
	process := usecase.NewProcessJob(jobs, &notifyResultRepo{}, nil, nil, notifyTx{},
		time.Second, time.Second, usecase.WithNotifier(n, 5*time.Second))
	ctrl := newTickerControl()
	r := startWorker(t, queue, process, worker.Options{
		Count: 1, PollInterval: time.Hour, Lease: 3 * time.Second, StepTimeout: 10 * time.Second,
		NewTicker: ctrl.factory,
	})

	r.w.Wake()
	waitSignal(t, n.entered, "notification was not attempted")
	waitSignal(t, jobs.transitions, "completion did not commit")
	r.cancel()

	err := waitSignal(t, n.errs, "shutdown did not interrupt the hung notification")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted notification err = %v, want context.Canceled", err)
	}
	select {
	case <-r.done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker lifecycle must finish within the shutdown budget, not wait NOTIFY_TIMEOUT")
	}
}

type stalledQueue struct {
	*fakeQueue

	release chan struct{}
}

func (q stalledQueue) ExtendLease(ctx context.Context, id, _ int64, _ time.Duration) error {
	q.extendSignal <- id
	<-ctx.Done()
	<-q.release
	return ctx.Err()
}

type stepCause chan error

func (p stepCause) ProcessJob(ctx context.Context, _ domain.Job) (domain.JobStatus, error) {
	<-ctx.Done()
	p <- context.Cause(ctx)
	return "", ctx.Err()
}

func TestHeartbeatStalledExtension(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := stalledQueue{fakeQueue: newFakeQueue(), release: make(chan struct{})}
		defer close(q.release)
		cause := make(stepCause, 1)
		r := startWorker(
			t,
			q,
			cause,
			worker.Options{Count: 1, Lease: 3 * time.Second, PollInterval: time.Hour, StepTimeout: time.Minute},
		)
		r.w.Wake()
		waitSignal(t, q.extendSignal, "no extension")
		<-time.After(2100 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-cause:
			if !errors.Is(err, domain.ErrLeaseLost) {
				t.Fatalf("step cause = %v", err)
			}
		default:
			t.Fatal("step still active after lease expiry")
		}
	})
}
