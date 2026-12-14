package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type fakeRecoverer struct {
	calls    chan struct{}
	returned chan struct{} // каждый возврат попытки
	release  chan struct{} // попытка удерживается до закрытия или отмены контекста

	active atomic.Int32
	max    atomic.Int32

	mu       sync.Mutex
	budgets  []time.Duration // бюджеты попыток из контекста
	fail     int             // первые fail попыток возвращают ошибку err
	err      error
	block    bool // попытка ждёт release или отмены контекста
	release0 int  // результат попыток после ошибок
}

func newFakeRecoverer() *fakeRecoverer {
	return &fakeRecoverer{calls: make(chan struct{}, 16), returned: make(chan struct{}, 16)}
}

func (f *fakeRecoverer) RecoverJobs(ctx context.Context) (int, error) {
	cur := f.active.Add(1)
	for prev := f.max.Load(); cur > prev; prev = f.max.Load() {
		if f.max.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.active.Add(-1)
	if d, ok := ctx.Deadline(); ok {
		f.mu.Lock()
		f.budgets = append(f.budgets, time.Until(d))
		f.mu.Unlock()
	}
	f.calls <- struct{}{}
	defer func() { f.returned <- struct{}{} }()
	f.mu.Lock()
	fail, err, block, release := f.fail, f.err, f.block, f.release0
	f.mu.Unlock()
	if fail > 0 {
		f.mu.Lock()
		f.fail--
		f.mu.Unlock()
		return 0, err
	}
	if block {
		select {
		case <-f.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if release > 0 {
		f.mu.Lock()
		f.release0--
		f.mu.Unlock()
		return 1, nil
	}
	return 0, nil
}

func (f *fakeRecoverer) waitCall(t *testing.T) {
	t.Helper()
	select {
	case <-f.calls:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery attempt did not start")
	}
}

func (f *fakeRecoverer) waitReturn(t *testing.T) {
	t.Helper()
	select {
	case <-f.returned:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery attempt did not finish")
	}
}

type fakeWaker struct{ wakes chan struct{} }

func newFakeWaker() *fakeWaker { return &fakeWaker{wakes: make(chan struct{}, 16)} }

func (w *fakeWaker) Wake() {
	select {
	case w.wakes <- struct{}{}:
	default:
	}
}

func startRecovery(t *testing.T, r *worker.Recovery) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("recovery did not stop")
		}
	})
	return cancel, done
}

func TestRecoveryFirstPassAndTicks(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.release0 = 3
	var logs lockedBuffer
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: 5 * time.Second, NewTicker: ctrl.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	rec.waitReturn(t)
	waitSignal(t, waker.wakes, "positive result must wake the dispatcher")
	budgets := rec.budgetsSnapshot()
	if len(budgets) != 1 || budgets[0] <= 0 || budgets[0] > 5*time.Second {
		t.Fatalf("attempt budget = %v, want within (0, 5s]", budgets)
	}
	out := logs.String()
	if !strings.Contains(out, "level=INFO") ||
		!strings.Contains(out, `msg="recovery released expired leases"`) ||
		!strings.Contains(out, "released=1") {
		t.Fatalf("recovery success missing from Info log: %s", out)
	}

	tick := ctrl.waitCreated(t, time.Minute)
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	waitSignal(t, waker.wakes, "tick result must wake the dispatcher")
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	waitSignal(t, waker.wakes, "second tick result must wake the dispatcher")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery did not stop")
	}
}

func TestRecoveryDoesNotWakeWithoutReleasedJobs(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: 5 * time.Second, NewTicker: ctrl.factory,
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	rec.waitReturn(t)
	tick := ctrl.waitCreated(t, time.Minute)
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	select {
	case <-waker.wakes:
		t.Fatal("zero released jobs must not wake the dispatcher")
	default:
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery waiting for the tick must stop on cancel")
	}
	if len(rec.calls) != 0 {
		t.Fatal("stopped recovery must not run new attempts")
	}
	select {
	case <-waker.wakes:
		t.Fatal("stop must not wake the dispatcher")
	default:
	}
}

func TestRecoveryAttemptsDoNotOverlap(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.block = true
	rec.release = make(chan struct{}, 4)
	releaseOne := func() { rec.release <- struct{}{} }
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: time.Hour, NewTicker: ctrl.factory,
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	releaseOne()
	rec.waitReturn(t)
	tick := ctrl.waitCreated(t, time.Minute)

	tick.tick()
	rec.waitCall(t)
	pending := make(chan struct{})
	go func() {
		tick.tick()
		close(pending)
	}()
	if len(rec.calls) != 0 {
		t.Fatal("recovery attempt must not overlap the in-flight attempt")
	}
	releaseOne()
	rec.waitReturn(t)
	rec.waitCall(t)
	releaseOne()
	rec.waitReturn(t)
	<-pending
	if got := rec.max.Load(); got != 1 {
		t.Fatalf("recovery concurrency = %d, want 1", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery did not stop")
	}
}

// lockedBuffer синхронизирует запись лога из горутины цикла с чтением в тесте.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRecoveryErrorWaitsNextTickAndLogsSafeCode(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.fail = 2
	rec.err = errors.New("pq: connection refused to postgres://user:secret@db:5432/jobs")
	rec.release0 = 1
	var logs lockedBuffer
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: 5 * time.Second, NewTicker: ctrl.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	rec.waitReturn(t)
	if len(rec.calls) != 0 {
		t.Fatal("recovery retried a failed attempt before the next tick")
	}
	tick := ctrl.waitCreated(t, time.Minute)
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	if len(rec.calls) != 0 {
		t.Fatal("recovery retried a failed attempt before the next tick")
	}
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	waitSignal(t, waker.wakes, "successful attempt after failures must wake the dispatcher")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery did not stop")
	}

	out := logs.String()
	if strings.Count(out, "recovery attempt failed") != 2 ||
		!strings.Contains(out, "error_code=recovery_attempt_failed") {
		t.Fatalf("recovery log missing safe error code: %s", out)
	}
	if strings.Contains(out, "connection refused") || strings.Contains(out, "secret") {
		t.Fatalf("recovery log exposed the raw driver error: %s", out)
	}
}

func TestRecoveryWrappedTimeoutLogsSafeCode(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.fail = 1
	rec.err = fmt.Errorf("secret driver details: %w", context.DeadlineExceeded)
	var logs lockedBuffer
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, newFakeWaker(), worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: time.Second, NewTicker: ctrl.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	startRecovery(t, r)
	ctrl.waitCreated(t, time.Minute)
	out := logs.String()
	if !strings.Contains(out, "error_code=recovery_attempt_timeout") || strings.Contains(out, "secret") {
		t.Fatalf("wrapped timeout must log only the safe code: %s", out)
	}
}

func TestRecoveryQueryTimeoutWaitsNextTick(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.block = true
	rec.release = make(chan struct{})
	rec.release0 = 1
	var logs lockedBuffer
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: 50 * time.Millisecond, NewTicker: ctrl.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	rec.waitReturn(t)
	budgets := rec.budgetsSnapshot()
	if len(budgets) != 1 || budgets[0] > 50*time.Millisecond {
		t.Fatalf("attempt budget = %v, want bounded by the query timeout", budgets)
	}
	if len(rec.calls) != 0 {
		t.Fatal("timed-out attempt must not retry before the next tick")
	}

	tick := ctrl.waitCreated(t, time.Minute)
	if !strings.Contains(logs.String(), "error_code=recovery_attempt_timeout") {
		t.Fatalf("timeout attempt must log the safe code: %s", logs.String())
	}

	rec.mu.Lock()
	rec.block = false
	rec.mu.Unlock()
	tick.tick()
	rec.waitCall(t)
	rec.waitReturn(t)
	waitSignal(t, waker.wakes, "successful pass after the timeout must wake the dispatcher")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery did not stop")
	}
}

func TestRecoveryStopCancelsInFlightQuery(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	rec := newFakeRecoverer()
	rec.block = true
	rec.release = make(chan struct{})
	var logs lockedBuffer
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(rec, waker, worker.RecoveryOptions{
		Interval: time.Minute, QueryTimeout: time.Hour, NewTicker: ctrl.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	cancel, done := startRecovery(t, r)

	rec.waitCall(t)
	cancel()
	rec.waitReturn(t)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery with a cancelled attempt must stop")
	}
	if strings.Contains(logs.String(), "recovery attempt failed") {
		t.Fatalf("shutdown cancellation must not be logged as an error: %s", logs.String())
	}
}

func (f *fakeRecoverer) budgetsSnapshot() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Duration, len(f.budgets))
	copy(out, f.budgets)
	return out
}

// recoveryBatchRepo возвращает один проход с несколькими failed для проверки пакета уведомлений.
type recoveryBatchRepo struct {
	usecase.JobRepository

	failed []usecase.FailedJob
}

func (r *recoveryBatchRepo) ReleaseExpired(context.Context, domain.RecoveryPolicy) (usecase.Released, error) {
	return usecase.Released{Returned: 1, Failed: r.failed}, nil
}

func recoveryBatch(n int) []usecase.FailedJob {
	batch := make([]usecase.FailedJob, 0, n)
	for i := range n {
		batch = append(batch, usecase.FailedJob{
			MeetingID: int64(10 + i),
			Owner:     domain.User{ID: int64(i + 1), Platform: domain.PlatformTelegram, ExternalID: "100"},
			Reason:    domain.RecoveryLimitExceeded,
		})
	}
	return batch
}

func TestRecoveryNotificationBatchBudget(t *testing.T) {
	t.Run("hung batch bounded by one budget", func(t *testing.T) { runRecoveryBatchBoundCase(t) })
	t.Run("shutdown interrupts in-flight batch", func(t *testing.T) { runRecoveryBatchShutdownCase(t) })
}

func runRecoveryBatchBoundCase(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { goleak.VerifyNone(t) })
	const notifyTimeout = 50 * time.Millisecond
	n := &hangNotifier{
		entered: make(chan struct{}, 4), errs: make(chan error, 4),
		contexts: make(chan context.Context, 4), pass: 2,
	}
	queue := usecase.NewJobQueue(&recoveryBatchRepo{failed: recoveryBatch(4)}, notifyTx{},
		domain.RecoveryPolicy{}, usecase.WithQueueNotifier(n, notifyTimeout))
	waker := newFakeWaker()
	ctrl := newTickerControl()
	r := worker.NewRecovery(queue, waker, worker.RecoveryOptions{
		Interval: time.Hour, QueryTimeout: 5 * time.Second, NewTicker: ctrl.factory,
	})
	cancel, done := startRecovery(t, r)

	waitSignal(t, waker.wakes, "recovery attempt did not finish")
	first := waitSignal(t, n.contexts, "first notification was not attempted")
	deadline, ok := first.Deadline()
	if !ok || !errors.Is(first.Err(), context.DeadlineExceeded) {
		t.Fatalf("batch context deadline set = %v, err = %v; want expired deadline", ok, first.Err())
	}
	for range 2 {
		next := waitSignal(t, n.contexts, "notification was not attempted")
		got, present := next.Deadline()
		if !present || got != deadline || next.Done() != first.Done() {
			t.Fatal("each send must share the same deadline and cancellation")
		}
	}
	select {
	case <-n.contexts:
		t.Fatal("remaining notifications must be skipped after the shared budget is exhausted")
	default:
	}
	cancel()
	<-done
}

func runRecoveryBatchShutdownCase(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { goleak.VerifyNone(t) })
	n := &hangNotifier{entered: make(chan struct{}, 4), errs: make(chan error, 4)}
	queue := usecase.NewJobQueue(&recoveryBatchRepo{failed: recoveryBatch(3)}, notifyTx{},
		domain.RecoveryPolicy{}, usecase.WithQueueNotifier(n, 5*time.Second))
	ctrl := newTickerControl()
	r := worker.NewRecovery(queue, newFakeWaker(), worker.RecoveryOptions{
		Interval: time.Hour, QueryTimeout: 5 * time.Second, NewTicker: ctrl.factory,
	})
	cancel, done := startRecovery(t, r)

	waitSignal(t, n.entered, "first notification was not attempted")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown must interrupt the in-flight notification batch and stop the loop")
	}
	if err := waitSignal(t, n.errs, "interrupted notification did not return"); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted notification err = %v, want context.Canceled", err)
	}
	select {
	case <-n.entered:
		t.Fatal("remaining notifications must not start after shutdown")
	default:
	}
}
