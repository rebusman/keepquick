//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type fakeCleanupQueue struct {
	job            domain.CleanupJob
	ready          bool
	claimErr       error
	claimLease     time.Duration
	claimCtxErr    error
	claimBounded   bool
	completedID    int64
	completedClaim int64
	completeCtxErr error
	completeErr    error
	postponedID    int64
	postponedClaim int64
	postponeAt     time.Time
	postponeCtxErr error
	postponeErr    error
	events         *[]string
}

func (f *fakeCleanupQueue) Claim(ctx context.Context, lease time.Duration) (domain.CleanupJob, bool, error) {
	*f.events = append(*f.events, "claim")
	f.claimLease = lease
	f.claimCtxErr = ctx.Err()
	_, f.claimBounded = ctx.Deadline()
	return f.job, f.ready, f.claimErr
}

func (f *fakeCleanupQueue) Complete(ctx context.Context, id int64, claimID int64) error {
	*f.events = append(*f.events, "complete")
	f.completeCtxErr = ctx.Err()
	f.completedID, f.completedClaim = id, claimID
	return f.completeErr
}

func (f *fakeCleanupQueue) Postpone(ctx context.Context, id int64, claimID int64, nextRunAt time.Time) error {
	*f.events = append(*f.events, "postpone")
	f.postponeCtxErr = ctx.Err()
	f.postponedID, f.postponedClaim, f.postponeAt = id, claimID, nextRunAt
	return f.postponeErr
}

// deadlineFiles — модель медленного файлового хранилища: Delete удерживает вызов до истечения
// срока контекста и возвращает заданный результат (nil — удаление успело точно к дедлайну).
type deadlineFiles struct{ err error }

func (d *deadlineFiles) Save(context.Context, string, io.Reader) error { return nil }

func (d *deadlineFiles) Delete(ctx context.Context, _ string) error {
	<-ctx.Done()
	return d.err
}

// observingFiles фиксирует порядок вызовов и отсутствие файлового вызова внутри транзакции.
type observingFiles struct {
	inner          *fakeFileStore
	events         *[]string
	tx             *fakeTxManager
	deleteInsideTx bool
}

func (o *observingFiles) Save(ctx context.Context, key string, stream io.Reader) error {
	return o.inner.Save(ctx, key, stream)
}

func (o *observingFiles) Delete(ctx context.Context, key string) error {
	*o.events = append(*o.events, "delete")
	if o.tx.ran {
		o.deleteInsideTx = true
	}
	return o.inner.Delete(ctx, key)
}

type cleanupFixture struct {
	queue  *fakeCleanupQueue
	files  *fakeFileStore
	obs    *observingFiles
	tx     *fakeTxManager
	clock  *speechTestClock
	logs   bytes.Buffer
	events []string
	uc     *Cleanup
}

func newCleanupFixture() *cleanupFixture {
	f := &cleanupFixture{
		queue: &fakeCleanupQueue{
			job:   domain.CleanupJob{ID: 11, MeetingID: 42, FileKey: "audio-key", ClaimID: 3},
			ready: true,
		},
		files: &fakeFileStore{saved: map[string][]byte{"audio-key": {1}}},
		tx:    &fakeTxManager{},
		clock: &speechTestClock{now: time.Unix(1000, 0)},
	}
	f.queue.events = &f.events
	f.obs = &observingFiles{inner: f.files, events: &f.events, tx: f.tx}
	f.uc = NewCleanup(f.queue, f.obs, f.tx, f.clock, CleanupOptions{
		Lease: 15 * time.Second, Timeout: 5 * time.Second, RetryInterval: 30 * time.Second,
		Logger: slog.New(slog.NewTextHandler(&f.logs, nil)),
	})
	return f
}

// Отсутствие файла возвращает тот же успех: фейк ниже всегда отвечает nil, а повторный
// Delete реального файла покрывает adapter/filestore TestSaveAndDelete.
func TestCleanupSuccessCompletesJob(t *testing.T) {
	f := newCleanupFixture()
	processed, err := f.uc.ProcessCleanup(t.Context())
	if err != nil || !processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if f.queue.completedID != 11 || f.queue.completedClaim != 3 {
		t.Fatalf("complete id/claim = %d/%d, want 11/3", f.queue.completedID, f.queue.completedClaim)
	}
	if f.queue.postponedID != 0 {
		t.Fatal("успех не должен переносить срок")
	}
	if strings.Join(f.events, ",") != "claim,delete,complete" {
		t.Fatalf("порядок вызовов: %v", f.events)
	}
	if f.obs.deleteInsideTx {
		t.Fatal("файловый вызов выполнен внутри транзакции")
	}
	if _, ok := f.files.saved["audio-key"]; ok {
		t.Fatal("файл не удалён")
	}
	if f.queue.claimLease != 15*time.Second {
		t.Fatalf("аренда захвата = %s", f.queue.claimLease)
	}
}

func TestCleanupFileErrorPostponesWithSafeDiagnostics(t *testing.T) {
	f := newCleanupFixture()
	f.files.deleteErr = errors.New("disk unavailable at secret path")
	processed, err := f.uc.ProcessCleanup(t.Context())
	if err != nil || !processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if f.queue.postponedID != 11 || f.queue.postponedClaim != 3 {
		t.Fatalf("postpone id/claim = %d/%d, want 11/3", f.queue.postponedID, f.queue.postponedClaim)
	}
	if want := f.clock.now.Add(30 * time.Second); !f.queue.postponeAt.Equal(want) {
		t.Fatalf("next_run_at = %s, want %s", f.queue.postponeAt, want)
	}
	if f.queue.completedID != 0 {
		t.Fatal("ошибка удаления не должна подтверждать задание")
	}
	logs := f.logs.String()
	if !strings.Contains(logs, "job_id=11") || !strings.Contains(logs, "meeting_id=42") ||
		!strings.Contains(logs, "error_code=file_delete_failed") {
		t.Fatalf("диагностика без безопасных полей: %s", logs)
	}
	if strings.Contains(logs, "audio-key") || strings.Contains(logs, "disk unavailable") ||
		strings.Contains(logs, "secret path") {
		t.Fatalf("небезопасные данные в логах: %s", logs)
	}
}

func TestCleanupStaleClaimKeepsQueue(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteErr error
		stageErr  error
	}{
		{"подтверждение устаревшим захватом", nil, domain.ErrLeaseLost},
		{"перенос устаревшим захватом", errors.New("disk unavailable"), domain.ErrLeaseLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCleanupFixture()
			f.files.deleteErr = tc.deleteErr
			if tc.deleteErr == nil {
				f.queue.completeErr = tc.stageErr
			} else {
				f.queue.postponeErr = tc.stageErr
			}
			processed, err := f.uc.ProcessCleanup(t.Context())
			if err != nil || !processed {
				t.Fatalf("устаревший захват не ошибка сценария: %v processed=%v", err, processed)
			}
		})
	}
}

func TestCleanupNoReadyJob(t *testing.T) {
	f := newCleanupFixture()
	f.queue.ready = false
	processed, err := f.uc.ProcessCleanup(t.Context())
	if err != nil || processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if strings.Join(f.events, ",") != "claim" {
		t.Fatalf("без задания не должно быть вызовов: %v", f.events)
	}
}

func TestCleanupShutdownKeepsJob(t *testing.T) {
	f := newCleanupFixture()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	processed, err := f.uc.ProcessCleanup(ctx)
	if err != nil || !processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if f.queue.postponedID != 0 || f.queue.completedID != 0 {
		t.Fatal("при остановке задание остаётся в БД без изменений")
	}
}

// slowCleanupFixture — сценарий с коротким таймаутом попытки и хранилищем,
// удерживающим Delete до истечения срока контекста.
func slowCleanupFixture(f *cleanupFixture, files *deadlineFiles) *Cleanup {
	return NewCleanup(f.queue, files, f.tx, f.clock, CleanupOptions{
		Lease: 100 * time.Millisecond, Timeout: 50 * time.Millisecond, RetryInterval: 30 * time.Second,
		Logger: slog.New(slog.NewTextHandler(&f.logs, nil)),
	})
}

func TestCleanupFileTimeoutStillPostpones(t *testing.T) {
	f := newCleanupFixture()
	uc := slowCleanupFixture(f, &deadlineFiles{err: context.DeadlineExceeded})
	processed, err := uc.ProcessCleanup(t.Context())
	if err != nil || !processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if f.queue.claimBounded != true {
		t.Fatal("захват задания выполняется без ограниченного контекста")
	}
	if f.queue.postponeCtxErr != nil {
		t.Fatalf("перенос срока получил отменённый контекст: %v", f.queue.postponeCtxErr)
	}
	if f.queue.postponedID != 11 || f.queue.postponedClaim != 3 {
		t.Fatalf("postpone id/claim = %d/%d, want 11/3", f.queue.postponedID, f.queue.postponedClaim)
	}
	if want := f.clock.now.Add(30 * time.Second); !f.queue.postponeAt.Equal(want) {
		t.Fatalf("next_run_at = %s, want %s", f.queue.postponeAt, want)
	}
	if f.queue.completedID != 0 {
		t.Fatal("таймаут удаления не должен подтверждать задание")
	}
}

func TestCleanupDeadlineSuccessStillCompletes(t *testing.T) {
	f := newCleanupFixture()
	uc := slowCleanupFixture(f, &deadlineFiles{err: nil})
	processed, err := uc.ProcessCleanup(t.Context())
	if err != nil || !processed {
		t.Fatalf("ProcessCleanup: %v processed=%v", err, processed)
	}
	if f.queue.completeCtxErr != nil {
		t.Fatalf("подтверждение получило отменённый контекст: %v", f.queue.completeCtxErr)
	}
	if f.queue.completedID != 11 || f.queue.completedClaim != 3 {
		t.Fatalf("complete id/claim = %d/%d, want 11/3", f.queue.completedID, f.queue.completedClaim)
	}
	if f.queue.postponedID != 0 {
		t.Fatal("успешное удаление не должно переносить срок")
	}
}

func TestCleanupErrorsCarrySafeJobContext(t *testing.T) {
	cause := errors.New("secret connection string audio-key")
	for _, tc := range []struct {
		stage       string
		jobID       int64
		meetingID   int64
		claimErr    error
		completeErr error
		postponeErr error
		fileErr     error
	}{
		{stage: "claim", claimErr: cause},
		{stage: "complete", jobID: 11, meetingID: 42, completeErr: cause},
		{stage: "postpone", jobID: 11, meetingID: 42, postponeErr: cause, fileErr: errors.New("secret file path")},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			f := newCleanupFixture()
			f.queue.claimErr = tc.claimErr
			f.queue.completeErr = tc.completeErr
			f.queue.postponeErr = tc.postponeErr
			f.files.deleteErr = tc.fileErr
			_, err := f.uc.ProcessCleanup(t.Context())
			if !errors.Is(err, cause) {
				t.Fatalf("cause lost: %v", err)
			}
			detail, ok := errors.AsType[*CleanupError](err)
			if !ok {
				t.Fatalf("missing cleanup error context: %v", err)
			}
			if detail.JobID != tc.jobID || detail.MeetingID != tc.meetingID {
				t.Fatalf("incorrect job identifiers: %+v", detail)
			}
			if !strings.Contains(err.Error(), "cleanup_"+tc.stage+"_failed") {
				t.Fatalf("missing safe error code: %v", err)
			}
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "audio-key") {
				t.Fatalf("unsafe error message: %v", err)
			}
		})
	}
}
