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

type fakeCommandEvents struct {
	claim       CommandClaim
	claimErr    error
	completeErr error
	lease       time.Duration
	completed   *CommandReply
	claimedAt   time.Time
	owner       int64
	eventID     string
}

func (f *fakeCommandEvents) ClaimCommand(
	_ context.Context,
	owner int64,
	eventID string,
	lease time.Duration,
) (CommandClaim, error) {
	f.owner, f.eventID, f.lease = owner, eventID, lease
	return f.claim, f.claimErr
}

func (f *fakeCommandEvents) CompleteCommand(
	_ context.Context,
	owner int64,
	eventID string,
	claimedAt time.Time,
	reply CommandReply,
) error {
	f.owner, f.eventID, f.claimedAt = owner, eventID, claimedAt
	f.completed = &reply
	return f.completeErr
}

func TestCommandDelivery(t *testing.T) {
	reply := &CommandReply{
		Parts: []string{"ответ"},
		File:  &CommandFile{Name: "result.txt", Text: "текст"},
	}
	events := &fakeCommandEvents{claim: CommandClaim{Reply: reply}}
	delivery := NewCommandDelivery(events, WithCommandLease(time.Minute))
	claim, err := delivery.Begin(t.Context(), 17, "evt-1")
	if err != nil || claim.Admitted || claim.Reply != reply {
		t.Fatalf("Begin = %+v, %v; want stored reply", claim, err)
	}
	if events.owner != 17 || events.eventID != "evt-1" || events.lease != time.Minute {
		t.Fatalf("claim called with owner=%d event=%q lease=%v", events.owner, events.eventID, events.lease)
	}

	events.claim = CommandClaim{}
	events.claimErr = errors.New("db down")
	if _, err = delivery.Begin(t.Context(), 17, "evt-1"); !errors.Is(err, events.claimErr) {
		t.Fatalf("want wrapped claim error, got %v", err)
	}

	events.claimErr = nil
	events.claim = CommandClaim{Admitted: true, ClaimedAt: time.Date(2025, 1, 10, 12, 0, 0, 0, time.UTC)}
	claim, err = delivery.Begin(t.Context(), 17, "evt-1")
	if err != nil || !claim.Admitted || !claim.ClaimedAt.Equal(events.claim.ClaimedAt) {
		t.Fatalf("Begin = %+v, %v; want admitted with claim version", claim, err)
	}
	events.completeErr = errors.New("db down")
	err = delivery.Complete(t.Context(), 17, "evt-1", claim.ClaimedAt, *reply)
	if !errors.Is(err, events.completeErr) || events.completed == nil || events.completed.File.Name != "result.txt" {
		t.Fatalf("Complete = %v, saved %+v", err, events.completed)
	}
	if !events.claimedAt.Equal(claim.ClaimedAt) {
		t.Fatalf("Complete claimedAt = %v, want %v", events.claimedAt, claim.ClaimedAt)
	}

	empty := NewCommandDelivery(&fakeCommandEvents{claimErr: errors.New("must not call")})
	claim, err = empty.Begin(t.Context(), 17, "")
	if err != nil || !claim.Admitted {
		t.Fatalf("Begin without event id = %+v, %v; want admitted", claim, err)
	}
	if err = empty.Complete(t.Context(), 17, "", time.Time{}, *reply); err != nil {
		t.Fatalf("Complete without event id: %v", err)
	}
}
