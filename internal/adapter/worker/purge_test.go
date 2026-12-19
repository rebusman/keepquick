package worker_test

import (
	"context"
	"testing"
	"time"

	"keepquick/internal/adapter/worker"
)

type fakePurger struct{ calls chan struct{} }

func (f fakePurger) Purge(context.Context) (int64, error) {
	f.calls <- struct{}{}
	return 0, nil
}

func TestPurgeWorkerRunsOnStartAndTickAndStops(t *testing.T) {
	ctl := newTickerControl()
	purger := fakePurger{calls: make(chan struct{}, 8)}
	w := worker.NewPurgeWorker(purger, worker.PurgeOptions{Interval: time.Hour, NewTicker: ctl.factory})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	wait := func(what string) {
		t.Helper()
		select {
		case <-purger.calls:
		case <-time.After(2 * time.Second):
			t.Fatalf("no purge pass %s", what)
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
