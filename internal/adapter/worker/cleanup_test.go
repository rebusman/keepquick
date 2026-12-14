package worker_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"keepquick/internal/adapter/worker"
	"keepquick/internal/usecase"
)

type fakeCleanupProcessor struct {
	calls   chan struct{}
	release chan struct{}
	mu      sync.Mutex
	ready   int
	active  atomic.Int32
	max     atomic.Int32
	done    int
	panics  int   // первые вызовы паникуют; значение имитирует утечку ключа файла
	err     error // ошибка вместо результата, пока fails > 0
	fails   int
}

func newFakeCleanupProcessor(ready int) *fakeCleanupProcessor {
	return &fakeCleanupProcessor{calls: make(chan struct{}, 16), ready: ready}
}

func (p *fakeCleanupProcessor) ProcessCleanup(_ context.Context) (bool, error) {
	cur := p.active.Add(1)
	for prev := p.max.Load(); cur > prev; prev = p.max.Load() {
		if p.max.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer p.active.Add(-1)
	select {
	case p.calls <- struct{}{}:
	default:
	}
	if p.panics > 0 {
		p.panics--
		panic("file audio-key removal")
	}
	if p.fails > 0 {
		p.fails--
		return true, p.err
	}
	if p.release != nil {
		<-p.release
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done++
	if p.ready > 0 {
		p.ready--
		return true, nil
	}
	return false, nil
}

func (p *fakeCleanupProcessor) waitCall(t *testing.T) {
	t.Helper()
	select {
	case <-p.calls:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup processor was not called")
	}
}

// Стартовый подбор обрабатывает все готовые задания и пустой опрос без ожидания тика;
// дальнейшие попытки — по одной на тик, последовательно.
func TestCleanupWorkerSequentialPerTick(t *testing.T) {
	defer goleak.VerifyNone(t)
	p := newFakeCleanupProcessor(3)
	control := newTickerControl()
	w := worker.NewCleanupWorker(p, worker.CleanupOptions{
		PollInterval: time.Minute, NewTicker: control.factory,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	p.waitCall(t)
	p.waitCall(t)
	p.waitCall(t)
	p.waitCall(t)
	tick := control.waitCreated(t, time.Minute)
	p.mu.Lock()
	if p.ready != 0 || p.done != 4 {
		p.mu.Unlock()
		t.Fatalf("стартовый подбор не завершился: done=%d ready=%d", p.done, p.ready)
	}
	p.mu.Unlock()

	tick.tick()
	p.waitCall(t)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not stop")
	}
	if got := p.max.Load(); got != 1 {
		t.Fatalf("параллелизм цикла = %d, want 1", got)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done != 5 {
		t.Fatalf("запросов очистки = %d, want 5 (три задания, пустой опрос, тик)", p.done)
	}
}

func TestCleanupWorkerStopWaitsCurrentAttempt(t *testing.T) {
	defer goleak.VerifyNone(t)
	p := newFakeCleanupProcessor(1)
	p.release = make(chan struct{})
	control := newTickerControl()
	w := worker.NewCleanupWorker(p, worker.CleanupOptions{
		PollInterval: time.Minute, NewTicker: control.factory,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	p.waitCall(t)
	cancel()
	select {
	case <-done:
		t.Fatal("цикл завершился, не дождавшись текущей попытки")
	case <-time.After(50 * time.Millisecond):
	}
	close(p.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not stop after attempt")
	}
}

func TestCleanupWorkerLogsAttemptErrors(t *testing.T) {
	defer goleak.VerifyNone(t)
	p := newFakeCleanupProcessor(0)
	p.fails, p.err = 1, &usecase.CleanupError{
		JobID: 31, MeetingID: 42, Code: "cleanup_complete_failed",
		Err: errors.New("connection refused: secret audio-key"),
	}
	var logs bytes.Buffer
	control := newTickerControl()
	w := worker.NewCleanupWorker(p, worker.CleanupOptions{
		PollInterval: time.Minute, NewTicker: control.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	p.waitCall(t)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not stop")
	}
	out := logs.String()
	for _, field := range []string{"cleanup attempt failed", "job_id=31", "meeting_id=42", "error_code=cleanup_complete_failed"} {
		if !strings.Contains(out, field) {
			t.Fatalf("cleanup log missing %q: %s", field, out)
		}
	}
	if strings.Contains(out, "connection refused") || strings.Contains(out, "audio-key") {
		t.Fatalf("cleanup log exposed raw error: %s", out)
	}
}

func TestCleanupWorkerSurvivesPanic(t *testing.T) {
	defer goleak.VerifyNone(t)
	p := newFakeCleanupProcessor(0)
	p.panics = 2
	var logs bytes.Buffer
	control := newTickerControl()
	w := worker.NewCleanupWorker(p, worker.CleanupOptions{
		PollInterval: time.Minute, NewTicker: control.factory,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	p.waitCall(t)
	tick := control.waitCreated(t, time.Minute)
	if len(p.calls) != 0 {
		t.Fatal("cleanup retried a panic before the next poll tick")
	}
	tick.tick()
	p.waitCall(t)
	tick.tick()
	p.waitCall(t)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not stop")
	}
	out := logs.String()
	if !strings.Contains(out, "error_code=cleanup_panic") {
		t.Fatalf("паника попытки очистки не залогирована: %s", out)
	}
	if strings.Contains(out, "audio-key") {
		t.Fatalf("значение паники утекло в лог: %s", out)
	}
	if strings.Contains(out, "cleanup attempt: cleanup attempt panicked") {
		t.Fatalf("panic error contains a duplicate prefix: %s", out)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done < 1 {
		t.Fatal("после паники не выполнено ни одной успешной попытки")
	}
}
