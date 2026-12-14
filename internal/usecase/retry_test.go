//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"

	"keepquick/internal/domain"
)

// commitObservingTx фиксирует число сигналов на момент завершения транзакции.
type commitObservingTx struct {
	inner         *fakeTxManager
	signal        *fakeJobSignal
	wakesAtCommit int
}

func (t *commitObservingTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	err := t.inner.WithinTx(ctx, fn)
	t.wakesAtCommit = t.signal.wakes
	return err
}

func TestRetryMeetingSignalsAfterCommit(t *testing.T) {
	repo := &fakeJobRepo{requeueStatus: domain.StatusCreated}
	signal := &fakeJobSignal{}
	tx := &commitObservingTx{inner: &fakeTxManager{}, signal: signal}
	uc := NewRetryMeeting(repo, tx, signal)

	status, err := uc.RetryMeeting(context.Background(), 7, 42)
	if err != nil {
		t.Fatalf("RetryMeeting: %v", err)
	}
	if status != domain.StatusCreated {
		t.Fatalf("status = %s, want created", status)
	}
	if repo.requeueOwner != 7 || repo.requeueID != 42 {
		t.Fatalf("requeue owner/id = %d/%d, want 7/42", repo.requeueOwner, repo.requeueID)
	}
	if !tx.inner.ran {
		t.Fatal("requeue must run inside TxManager")
	}
	if tx.wakesAtCommit != 0 {
		t.Fatalf("signal sent before commit: %d wakes", tx.wakesAtCommit)
	}
	if signal.wakes != 1 {
		t.Fatalf("wakes = %d, want 1 after commit", signal.wakes)
	}
}

func TestRetryMeetingRejectionKeepsSignal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status domain.JobStatus
		err    error
	}{
		{"чужая или отсутствующая", "", domain.ErrNotFound},
		{"completed", domain.StatusCompleted, domain.ErrInvalidTransition},
		{"created", domain.StatusCreated, domain.ErrInvalidTransition},
		{"processing", domain.StatusProcessing, domain.ErrInvalidTransition},
		{"transcribed", domain.StatusTranscribed, domain.ErrInvalidTransition},
		{"summarized", domain.StatusSummarized, domain.ErrInvalidTransition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeJobRepo{requeueStatus: tc.status, requeueErr: tc.err}
			signal := &fakeJobSignal{}
			uc := NewRetryMeeting(repo, &fakeTxManager{}, signal)

			status, err := uc.RetryMeeting(context.Background(), 7, 42)
			if !errors.Is(err, tc.err) {
				t.Fatalf("err = %v, want %v", err, tc.err)
			}
			if status != tc.status {
				t.Fatalf("status = %s, want %s для ответа", status, tc.status)
			}
			if signal.wakes != 0 {
				t.Fatalf("wakes = %d, want 0 при отказе", signal.wakes)
			}
		})
	}
}

func TestRetryMeetingCommitFailureNoSignal(t *testing.T) {
	repo := &fakeJobRepo{requeueStatus: domain.StatusCreated}
	signal := &fakeJobSignal{}
	tx := &fakeTxManager{commitErr: ErrCommitUncertain}
	uc := NewRetryMeeting(repo, tx, signal)

	_, err := uc.RetryMeeting(context.Background(), 7, 42)
	if !errors.Is(err, ErrCommitUncertain) {
		t.Fatalf("err = %v, want ErrCommitUncertain", err)
	}
	if signal.wakes != 0 {
		t.Fatalf("wakes = %d, want 0 без подтверждённого коммита", signal.wakes)
	}
}
