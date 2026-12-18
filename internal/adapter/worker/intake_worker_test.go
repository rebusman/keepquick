package worker_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type intakeFiles struct{}

func (intakeFiles) Save(_ context.Context, _ string, _ io.Reader) error { return nil }
func (intakeFiles) Delete(_ context.Context, _ string) error            { return nil }

type intakeMeetings struct{}

func (intakeMeetings) FindEvent(_ context.Context, _ int64, _ string) (usecase.ProcessedEvent, error) {
	return usecase.ProcessedEvent{}, domain.ErrNotFound
}

func (intakeMeetings) Create(_ context.Context, owner int64, m domain.Meeting) (domain.Meeting, error) {
	m.ID = 1
	m.UserID = owner
	return m, nil
}

func (intakeMeetings) Exists(_ context.Context, _ int64, _ int64) (bool, error) { return true, nil }

func (intakeMeetings) Delete(_ context.Context, _ int64, _ int64) error { return nil }

type intakeJobs struct{}

func (intakeJobs) Create(_ context.Context, _ int64, meetingID int64) (domain.Job, error) {
	return domain.Job{ID: 1, MeetingID: meetingID, Status: domain.StatusCreated}, nil
}

func (intakeJobs) Claim(_ context.Context, _ int, _ time.Duration) ([]domain.Job, error) {
	return nil, nil
}

func (intakeJobs) Extend(_ context.Context, _ int64, _ int64, _ time.Duration) error { return nil }

func (intakeJobs) Transition(
	_ context.Context, _ int64, _ int64, _, _ domain.JobStatus, _ usecase.TransitionOpts,
) error {
	return nil
}

func (intakeJobs) Requeue(_ context.Context, _ int64, _ int64) (domain.JobStatus, error) {
	return domain.StatusCreated, nil
}

func (intakeJobs) ReleaseExpired(_ context.Context, _ domain.RecoveryPolicy) (usecase.Released, error) {
	return usecase.Released{}, nil
}

type intakeTx struct{}

func (intakeTx) WithinTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func TestIntakeDoesNotBlockOnProcessing(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	q := newFakeQueue()
	p := newFakeProcessor()
	ctrl := newTickerControl()
	r := startWorker(t, q, p, worker.Options{
		Count: 1, PollInterval: 2 * time.Second, Lease: 3 * time.Second, StepTimeout: 5 * time.Second,
		NewTicker: ctrl.factory,
	})

	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 20<<20),
		intakeFiles{}, nil, intakeMeetings{}, intakeJobs{}, intakeTx{}, r.w, nil,
	)

	res, err := upload.UploadMeeting(context.Background(), 1, usecase.UploadInput{
		Format: "ogg", MIME: "audio/ogg", Content: strings.NewReader("OggS voice"),
	})
	if err != nil || res.ID == 0 {
		t.Fatalf("upload must return promptly: res=%+v err=%v", res, err)
	}

	waitSignal(t, p.entered, "processing should start independently of intake")
	select {
	case <-p.returned:
		t.Fatal("intake must not wait for processing to finish")
	default:
	}
	close(p.release)
}

func (intakeJobs) Stats(context.Context) (usecase.QueueStats, error) {
	return usecase.QueueStats{}, nil
}
