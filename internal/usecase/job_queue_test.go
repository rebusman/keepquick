//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type queueJobRepo struct {
	stats       QueueStats
	statsErr    error
	statsCtx    context.Context
	available   int
	claimLimit  int
	claimLease  time.Duration
	extendID    int64
	extendClaim int64
	extendLease time.Duration
	extendErr   error

	releaseCalls  int
	releaseCtx    context.Context
	released      Released
	releaseErr    error
	releasePolicy domain.RecoveryPolicy
}

func (f *queueJobRepo) Stats(ctx context.Context) (QueueStats, error) {
	f.statsCtx = ctx
	return f.stats, f.statsErr
}

func TestQueueStats(t *testing.T) {
	ctx := t.Context()
	repo := &queueJobRepo{stats: QueueStats{
		ByStatus: map[domain.JobStatus]int64{
			domain.StatusCreated:     7,
			domain.StatusProcessing:  0,
			domain.StatusTranscribed: 0,
			domain.StatusSummarized:  0,
			domain.StatusCompleted:   0,
			domain.StatusFailed:      0,
		},
		OldestUnfinishedAge: time.Minute,
	}}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{})
	stats, err := q.QueueStats(ctx)
	if err != nil || stats.ByStatus[domain.StatusCreated] != 7 || stats.OldestUnfinishedAge != time.Minute ||
		repo.statsCtx != ctx {
		t.Fatalf("stats=%+v err=%v context=%v", stats, err, repo.statsCtx)
	}
	repo.statsErr = errors.New("stats unavailable")
	if _, err = q.QueueStats(ctx); !errors.Is(err, repo.statsErr) {
		t.Fatalf("error not preserved: %v", err)
	}
}

func (f *queueJobRepo) Create(_ context.Context, _ int64, _ int64) (domain.Job, error) {
	return domain.Job{}, nil
}

func (f *queueJobRepo) Claim(_ context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	f.claimLimit = limit
	f.claimLease = lease
	n := min(limit, f.available)
	jobs := make([]domain.Job, 0, n)
	for i := range n {
		jobs = append(jobs, domain.Job{ID: int64(i + 1), Status: domain.StatusProcessing, ClaimID: 1})
	}
	return jobs, nil
}

func (f *queueJobRepo) Extend(_ context.Context, id int64, claimID int64, lease time.Duration) error {
	f.extendID = id
	f.extendClaim = claimID
	f.extendLease = lease
	return f.extendErr
}

func (f *queueJobRepo) Transition(_ context.Context, _ int64, _ int64, _, _ domain.JobStatus, _ TransitionOpts) error {
	return nil
}

func (f *queueJobRepo) Requeue(_ context.Context, _ int64, _ int64) (domain.JobStatus, error) {
	return domain.StatusCreated, nil
}

func (f *queueJobRepo) ReleaseExpired(ctx context.Context, policy domain.RecoveryPolicy) (Released, error) {
	f.releaseCalls++
	f.releaseCtx = ctx
	f.releasePolicy = policy
	if f.releaseErr != nil {
		return Released{}, f.releaseErr
	}
	return f.released, nil
}

func TestClaimJobsBoundedByLimit(t *testing.T) {
	repo := &queueJobRepo{available: 10}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{})

	jobs, err := q.ClaimJobs(context.Background(), 3, time.Minute)
	if err != nil {
		t.Fatalf("ClaimJobs: %v", err)
	}
	if len(jobs) != 3 {
		t.Fatalf("claimed %d jobs, want 3 (limit)", len(jobs))
	}
	if repo.claimLimit != 3 || repo.claimLease != time.Minute {
		t.Fatalf("repo got limit=%d lease=%v, want 3/1m", repo.claimLimit, repo.claimLease)
	}

	if jobs, err = q.ClaimJobs(context.Background(), 0, time.Minute); err != nil || jobs != nil {
		t.Fatalf("zero free slots must not claim: jobs=%v err=%v", jobs, err)
	}
}

func TestExtendLeasePassesClaim(t *testing.T) {
	repo := &queueJobRepo{}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{})
	if err := q.ExtendLease(context.Background(), 7, 42, time.Minute); err != nil {
		t.Fatalf("ExtendLease: %v", err)
	}
	if repo.extendID != 7 || repo.extendClaim != 42 || repo.extendLease != time.Minute {
		t.Fatalf("repo got id=%d claim=%d lease=%v, want 7/42/1m", repo.extendID, repo.extendClaim, repo.extendLease)
	}
}

func TestExtendLeaseCommitFailure(t *testing.T) {
	repo := &queueJobRepo{}
	q := NewJobQueue(repo, &fakeTxManager{commitErr: ErrCommitUncertain}, domain.RecoveryPolicy{})
	if err := q.ExtendLease(t.Context(), 7, 42, time.Minute); !errors.Is(err, ErrCommitUncertain) {
		t.Fatalf("unconfirmed extension returned %v", err)
	}
	repo.extendErr = domain.ErrLeaseLost
	if err := q.ExtendLease(t.Context(), 7, 42, time.Minute); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("stale claim returned %v", err)
	}
}

func TestRecoverJobsReturnsCountInTx(t *testing.T) {
	repo := &queueJobRepo{released: Released{Returned: 3}}
	tx := &fakeTxManager{}
	policy := domain.RecoveryPolicy{MaxReturns: 2}
	q := NewJobQueue(repo, tx, policy)
	ctx := context.Background()

	n, err := q.RecoverJobs(ctx)
	if err != nil {
		t.Fatalf("RecoverJobs: %v", err)
	}
	if n != 3 {
		t.Fatalf("RecoverJobs returned %d, want 3", n)
	}
	if repo.releaseCalls != 1 {
		t.Fatalf("ReleaseExpired called %d times, want 1", repo.releaseCalls)
	}
	if repo.releasePolicy != policy {
		t.Fatalf("recovery policy = %+v, want %+v", repo.releasePolicy, policy)
	}
	if repo.releaseCtx != ctx {
		t.Fatal("RecoverJobs must pass the caller context to the repository")
	}
	if !tx.ran {
		t.Fatal("RecoverJobs must run the command inside TxManager")
	}
}

func TestRecoverJobsWrapsRepositoryError(t *testing.T) {
	boom := errors.New("db unavailable")
	repo := &queueJobRepo{releaseErr: boom}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{})

	n, err := q.RecoverJobs(context.Background())
	if n != 0 {
		t.Fatalf("RecoverJobs returned %d on error, want 0", n)
	}
	if err == nil {
		t.Fatal("RecoverJobs must return an error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("RecoverJobs must wrap the repository error, got %v", err)
	}
}

// commitTrackingTx отмечает завершение коммита, чтобы тест проверял отправку после него.
type commitTrackingTx struct {
	committed bool
	commitErr error
}

func (tx *commitTrackingTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		return err
	}
	tx.committed = true
	return tx.commitErr
}

func TestRecoverJobsNotifications(t *testing.T) {
	t.Run("failed after limit notified after commit", func(t *testing.T) { runRecoveryNotifyCase(t) })
	t.Run("rollback sends nothing", func(t *testing.T) { runRecoveryRollbackNotifyCase(t) })
	t.Run("second pass over already failed sends nothing", func(t *testing.T) { runRecoverySecondPassCase(t) })
	t.Run("returned count unchanged by failed", func(t *testing.T) { runRecoveryCountCase(t) })
}

func recoveryFailedJob() FailedJob {
	return FailedJob{MeetingID: 10, Owner: notifyOwner(), Reason: domain.RecoveryLimitExceeded}
}

func runRecoveryNotifyCase(t *testing.T) {
	t.Helper()
	repo := &queueJobRepo{released: Released{Returned: 2, Failed: []FailedJob{recoveryFailedJob()}}}
	tx := &commitTrackingTx{}
	n := &fakeNotifier{hook: func() {
		if !tx.committed {
			t.Fatal("recovery notification must be sent after commit")
		}
	}}
	q := NewJobQueue(repo, tx, domain.RecoveryPolicy{MaxReturns: 1}, WithQueueNotifier(n, 10*time.Second))

	returned, err := q.RecoverJobs(t.Context())
	if err != nil || returned != 2 {
		t.Fatalf("RecoverJobs = %d, %v; want 2 returned without error", returned, err)
	}
	if len(n.calls) != 1 {
		t.Fatalf("notifications = %d, want 1", len(n.calls))
	}
	c := n.calls[0]
	if c.event.Kind != NotifyFailed || c.event.MeetingID != 10 ||
		c.event.Reason != domain.RecoveryLimitExceeded || c.to != notifyOwner() {
		t.Fatalf("event = %+v to %+v, want failed recovery_limit_exceeded for meeting 10", c.event, c.to)
	}
}

func runRecoveryRollbackNotifyCase(t *testing.T) {
	t.Helper()
	repo := &queueJobRepo{released: Released{Returned: 2, Failed: []FailedJob{recoveryFailedJob()}}}
	tx := &commitTrackingTx{commitErr: errors.New("commit failed")}
	n := &fakeNotifier{}
	q := NewJobQueue(repo, tx, domain.RecoveryPolicy{MaxReturns: 1}, WithQueueNotifier(n, 10*time.Second))

	returned, err := q.RecoverJobs(t.Context())
	if err == nil || returned != 0 {
		t.Fatalf("RecoverJobs = %d, %v; want 0 with commit error", returned, err)
	}
	if len(n.calls) != 0 {
		t.Fatalf("rollback must not notify, events = %v", n.kinds())
	}
}

func runRecoverySecondPassCase(t *testing.T) {
	t.Helper()
	repo := &queueJobRepo{released: Released{Returned: 1}}
	n := &fakeNotifier{}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{MaxReturns: 1},
		WithQueueNotifier(n, 10*time.Second))

	returned, err := q.RecoverJobs(t.Context())
	if err != nil || returned != 1 {
		t.Fatalf("RecoverJobs = %d, %v; want 1", returned, err)
	}
	if len(n.calls) != 0 {
		t.Fatalf("pass without new failed must not notify, events = %v", n.kinds())
	}
}

func runRecoveryCountCase(t *testing.T) {
	t.Helper()
	repo := &queueJobRepo{released: Released{Returned: 3, Failed: []FailedJob{recoveryFailedJob()}}}
	n := &fakeNotifier{}
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{}, WithQueueNotifier(n, 10*time.Second))

	returned, err := q.RecoverJobs(t.Context())
	if err != nil || returned != 3 {
		t.Fatalf("RecoverJobs = %d, %v; want 3 (failed must not change the count)", returned, err)
	}
}

// blockingNotifier имитирует зависшую платформу: отправка возвращается только по отмене контекста.
type blockingNotifier struct {
	entered  chan struct{}
	errs     chan error
	contexts chan context.Context
	pass     int
}

func newBlockingNotifier() *blockingNotifier {
	return &blockingNotifier{
		entered: make(chan struct{}, 8), errs: make(chan error, 8),
		contexts: make(chan context.Context, 8),
	}
}

func (n *blockingNotifier) Notify(ctx context.Context, _ domain.User, _ NotifyEvent) {
	n.contexts <- ctx
	select {
	case n.entered <- struct{}{}:
	default:
	}
	if n.pass > 0 {
		n.pass--
		return
	}
	<-ctx.Done()
	n.errs <- ctx.Err()
}

func recoveryFailedBatch(n int) []FailedJob {
	batch := make([]FailedJob, 0, n)
	for i := range n {
		batch = append(batch, FailedJob{
			MeetingID: int64(10 + i), Owner: notifyOwner(), Reason: domain.RecoveryLimitExceeded,
		})
	}
	return batch
}

func TestRecoverJobsNotificationBudget(t *testing.T) {
	t.Run("hung send bounded by shared budget", func(t *testing.T) { runRecoveryBudgetBoundCase(t) })
	t.Run("shutdown stops remaining sends", func(t *testing.T) { runRecoveryShutdownPriorityCase(t) })
}

func runRecoveryBudgetBoundCase(t *testing.T) {
	t.Helper()
	const timeout = 80 * time.Millisecond
	repo := &queueJobRepo{released: Released{Failed: recoveryFailedBatch(4)}}
	n := newBlockingNotifier()
	n.pass = 2
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{}, WithQueueNotifier(n, timeout))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned, err := q.RecoverJobs(ctx)
		if err != nil || returned != 0 {
			t.Errorf("RecoverJobs = %d, %v; want 0 without error", returned, err)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recovery attempt did not finish")
	}
	if got := len(n.contexts); got != 3 {
		t.Fatalf("notification calls = %d, want two quick sends and one expired send", got)
	}
	first := <-n.contexts
	deadline, ok := first.Deadline()
	if !ok || !errors.Is(first.Err(), context.DeadlineExceeded) {
		t.Fatalf("batch context deadline set = %v, err = %v; want expired deadline", ok, first.Err())
	}
	for range 2 {
		next := <-n.contexts
		got, present := next.Deadline()
		if !present || got != deadline || next.Done() != first.Done() {
			t.Fatal("each send must share the same deadline and cancellation")
		}
	}
}

func runRecoveryShutdownPriorityCase(t *testing.T) {
	t.Helper()
	const timeout = 5 * time.Second
	repo := &queueJobRepo{released: Released{Failed: recoveryFailedBatch(3)}}
	n := newBlockingNotifier()
	q := NewJobQueue(repo, &fakeTxManager{}, domain.RecoveryPolicy{}, WithQueueNotifier(n, timeout))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := q.RecoverJobs(ctx); err != nil {
			t.Errorf("RecoverJobs: %v", err)
		}
	}()
	select {
	case <-n.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first send was not attempted")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown must interrupt the batch promptly, not wait for the full budget")
	}
	select {
	case <-n.entered:
		t.Fatal("remaining sends must not start after shutdown")
	default:
	}
}
