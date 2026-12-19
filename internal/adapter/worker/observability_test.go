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

	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type observedQueue struct {
	calls   chan struct{}
	err     error
	claimed atomic.Bool
}

func (q *observedQueue) ClaimJobs(context.Context, int, time.Duration) ([]domain.Job, error) {
	q.calls <- struct{}{}
	if q.err != nil || q.claimed.Swap(true) {
		return nil, q.err
	}
	return []domain.Job{{ID: 1, MeetingID: 2, Status: domain.StatusProcessing}}, nil
}

func (q *observedQueue) ExtendLease(context.Context, int64, int64, time.Duration) error { return nil }

type observedProcessor struct{}

func (observedProcessor) ProcessJob(_ context.Context, job domain.Job) (domain.JobStatus, error) {
	switch job.Status {
	case domain.StatusProcessing:
		return domain.StatusTranscribed, nil
	case domain.StatusTranscribed:
		return domain.StatusSummarized, nil
	case domain.StatusSummarized, domain.StatusCreated, domain.StatusCompleted, domain.StatusFailed:
		return domain.StatusCompleted, nil
	default:
		return domain.StatusCompleted, nil
	}
}

type observedMetrics struct {
	mu                   sync.Mutex
	busy, peak, finished int
	steps                []string
	done                 chan struct{}
}

func (m *observedMetrics) WorkerBusy(delta int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.busy += delta
	m.peak = max(m.peak, m.busy)
}

func (m *observedMetrics) StepFinished(step string, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps = append(m.steps, step)
}

func (m *observedMetrics) JobFinished(string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.finished++
	m.done <- struct{}{}
}

func TestWorkerObservability(t *testing.T) {
	t.Run("success", func(t *testing.T) { runWorkerObservation(t, nil, "") })
	for _, claim := range []struct {
		name string
		err  error
		code string
	}{
		{"claim error", errors.New("driver-secret"), "claim_failed"},
		{"claim timeout", fmt.Errorf("claim jobs: %w", context.DeadlineExceeded), "claim_timeout"},
	} {
		t.Run(claim.name, func(t *testing.T) { runWorkerObservation(t, claim.err, claim.code) })
	}
}

type statsSource struct {
	calls   chan context.Context
	release chan struct{}
	err     error
	n       atomic.Int64
}

func (s *statsSource) QueueStats(ctx context.Context) (usecase.QueueStats, error) {
	s.calls <- ctx
	if s.n.Add(1) == 1 {
		return usecase.QueueStats{}, s.err
	}
	select {
	case <-s.release:
		return usecase.QueueStats{OldestUnfinishedAge: time.Minute}, nil
	case <-ctx.Done():
		return usecase.QueueStats{}, ctx.Err()
	}
}

type statsSink struct{ values chan usecase.QueueStats }

func (s statsSink) SetQueue(value usecase.QueueStats) { s.values <- value }

func TestStatsLoop(t *testing.T) {
	t.Run("database failure", func(t *testing.T) {
		runStatsLoop(t, errors.New("secret-driver"), "queue_stats_failed", "secret-driver")
	})
	t.Run("query timeout", func(t *testing.T) {
		runStatsLoop(t, fmt.Errorf("queue stats: %w", context.DeadlineExceeded),
			"queue_stats_timeout", "queue stats:")
	})
}

func runStatsLoop(t *testing.T, firstErr error, code, leak string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	control := newTickerControl()
	source := &statsSource{
		calls: make(chan context.Context, 10), release: make(chan struct{}, 1), err: firstErr,
	}
	sink := statsSink{values: make(chan usecase.QueueStats, 10)}
	var logs bytes.Buffer
	s := worker.NewStats(source, sink, worker.StatsOptions{
		Interval: time.Second, QueryTimeout: time.Minute, NewTicker: control.factory,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	first := <-source.calls
	if _, ok := first.Deadline(); !ok {
		t.Fatal("missing query timeout")
	}
	ticker := control.waitCreated(t, time.Second)
	select {
	case <-sink.values:
		t.Fatal("error replaced snapshot")
	default:
	}
	ticker.tick()
	<-source.calls
	source.release <- struct{}{}
	if value := <-sink.values; value.OldestUnfinishedAge != time.Minute {
		t.Fatal(value)
	}
	ticker.tick()
	<-source.calls
	cancel()
	<-done
	if !strings.Contains(logs.String(), code) || strings.Contains(logs.String(), leak) {
		t.Fatal("unsafe statistics log")
	}
}

func runWorkerObservation(t *testing.T, claimErr error, code string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	control := newTickerControl()
	queue := &observedQueue{calls: make(chan struct{}, 10), err: claimErr}
	var logs bytes.Buffer
	var clock atomic.Int64
	metrics := &observedMetrics{done: make(chan struct{}, 1)}
	w := worker.New(queue, observedProcessor{}, worker.Options{
		Count: 1, PollInterval: time.Second, Lease: time.Minute, StepTimeout: time.Minute,
		NewTicker: control.factory, Metrics: metrics,
		Now:    func() time.Time { return time.Unix(clock.Add(1), 0) },
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if !w.LastTick().IsZero() {
		t.Fatal("tick before Run")
	}
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	ticker := control.waitCreated(t, time.Second)
	ticker.tick()
	<-queue.calls
	if claimErr != nil {
		ticker.tick()
		<-queue.calls
	} else {
		<-metrics.done
	}
	cancel()
	<-done
	if w.LastTick().IsZero() || clock.Load() < 3 {
		t.Fatal("dispatcher did not update tick")
	}
	checkWorkerObservation(t, code, logs.String(), metrics)
}

func checkWorkerObservation(t *testing.T, code, logs string, metrics *observedMetrics) {
	t.Helper()
	if code != "" {
		if !strings.Contains(logs, code) || strings.Contains(logs, "driver-secret") ||
			strings.Contains(logs, "context deadline exceeded") {
			t.Fatalf("unsafe or missing claim log %q: %s", code, logs)
		}
		return
	}
	if metrics.busy != 0 || metrics.peak != 1 || metrics.finished != 1 ||
		strings.Join(metrics.steps, ",") != "recognize,summarize,complete" {
		t.Fatalf("unexpected worker metrics: %+v", metrics)
	}
}
