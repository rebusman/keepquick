package worker_test

import (
	"context"
	"testing"
	"time"

	"keepquick/internal/adapter/worker"
)

type fakeSweeper struct{ calls chan struct{} }

func (f fakeSweeper) Sweep(context.Context) (int64, error) {
	f.calls <- struct{}{}
	return 0, nil
}

func TestSweepWorkerRunsOnStartAndTickAndStops(t *testing.T) {
	ctl := newTickerControl()
	sweeper := fakeSweeper{calls: make(chan struct{}, 8)}
	w := worker.NewSweepWorker(sweeper, worker.SweepOptions{Interval: time.Hour, NewTicker: ctl.factory})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	wait := func(what string) {
		t.Helper()
		select {
		case <-sweeper.calls:
		case <-time.After(2 * time.Second):
			t.Fatalf("no sweep pass %s", what)
		}
	}
	wait("on start")
	ctl.waitCreated(t, time.Hour).tick()
	wait("on tick")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop on cancel")
	}
}
