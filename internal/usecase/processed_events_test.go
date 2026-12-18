//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakePurger struct {
	before time.Time
	n      int64
	err    error
}

func (f *fakePurger) PurgeProcessedEvents(_ context.Context, before time.Time) (int64, error) {
	f.before = before
	return f.n, f.err
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

func TestProcessedEventsCleanup(t *testing.T) {
	now := time.Date(2025, 1, 10, 12, 0, 0, 0, time.UTC)
	repo := &fakePurger{n: 3}
	n, err := NewProcessedEventsPurge(repo, fixedClock{now}, 7*24*time.Hour).Purge(t.Context())
	if err != nil || n != 3 {
		t.Fatalf("purge = %d, %v; want 3, nil", n, err)
	}
	if want := now.Add(-7 * 24 * time.Hour); !repo.before.Equal(want) {
		t.Fatalf("cutoff = %v, want %v", repo.before, want)
	}

	repo.err = errors.New("db down")
	_, err = NewProcessedEventsPurge(repo, fixedClock{now}, time.Hour).Purge(t.Context())
	if !errors.Is(err, repo.err) {
		t.Fatalf("want wrapped db error, got %v", err)
	}
}
