//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

const (
	intakeMaxSize = 20 << 20
	dupWorkers    = 2
)

type intakeSignal struct{ wakes int }

func (s *intakeSignal) Wake() { s.wakes++ }

type intakeFixture struct {
	upload    *usecase.UploadUseCase
	users     *usecase.UserUseCase
	pool      *pgxpool.Pool
	signal    *intakeSignal
	fileDir   string
	sampleDir string
}

func newIntakeFixture(t *testing.T) *intakeFixture {
	t.Helper()
	pool := startMigratedPool(t)
	fileDir := t.TempDir()
	sampleDir := t.TempDir()
	signal := &intakeSignal{}
	policy := domain.NewUploadPolicy([]string{"ogg", "mp3", "m4a", "wav", "txt"}, intakeMaxSize)
	upload := usecase.NewUploadUseCase(policy,
		filestore.NewLocalFileStore(fileDir),
		samples.NewLocalSampleSource(sampleDir),
		postgres.NewMeetingRepository(pool),
		postgres.NewJobRepository(pool),
		postgres.NewTxManager(pool),
		signal, nil)
	return &intakeFixture{
		upload:    upload,
		users:     usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil),
		pool:      pool,
		signal:    signal,
		fileDir:   fileDir,
		sampleDir: sampleDir,
	}
}

type failingJobRepo struct{ inner usecase.JobRepository }

func (f *failingJobRepo) Create(ctx context.Context, owner int64, meetingID int64) (domain.Job, error) {
	if _, err := f.inner.Create(ctx, owner, meetingID); err != nil {
		return domain.Job{}, err
	}
	return domain.Job{}, errors.New("forced job failure after insert")
}

func (f *failingJobRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	return f.inner.Claim(ctx, limit, lease)
}

func (f *failingJobRepo) Extend(ctx context.Context, id, claimID int64, lease time.Duration) error {
	return f.inner.Extend(ctx, id, claimID, lease)
}

func (f *failingJobRepo) Transition(
	ctx context.Context, id, claimID int64, from, to domain.JobStatus, opts usecase.TransitionOpts,
) error {
	return f.inner.Transition(ctx, id, claimID, from, to, opts)
}

func (f *failingJobRepo) Requeue(ctx context.Context, owner, id int64) (domain.JobStatus, error) {
	return f.inner.Requeue(ctx, owner, id)
}

func (f *failingJobRepo) ReleaseExpired(ctx context.Context, policy domain.RecoveryPolicy) (usecase.Released, error) {
	return f.inner.ReleaseExpired(ctx, policy)
}

func TestIntakeVoiceAndSample(t *testing.T) {
	f := newIntakeFixture(t)
	ctx := t.Context()
	user, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "tg-voice")
	require.NoError(t, err)

	res, err := f.upload.UploadMeeting(ctx, user.ID, usecase.UploadInput{
		Format: "ogg", MIME: "audio/ogg", Content: strings.NewReader("OggSvoice bytes"),
	})
	require.NoError(t, err)
	require.NotZero(t, res.ID)
	require.Equal(t, domain.StatusCreated, res.Status)

	var owner int64
	var sourceName, fileKey, mime string
	var size int64
	err = f.pool.QueryRow(ctx,
		`SELECT user_id, source_name, file_key, mime, size_bytes FROM meetings WHERE id = $1`, res.ID).
		Scan(&owner, &sourceName, &fileKey, &mime, &size)
	require.NoError(t, err)
	require.Equal(t, user.ID, owner)
	require.Empty(t, sourceName)
	require.Equal(t, "audio/ogg", mime)
	require.Equal(t, int64(len("OggSvoice bytes")), size)
	require.NotEmpty(t, fileKey)

	data, err := os.ReadFile(filepath.Join(f.fileDir, fileKey))
	require.NoError(t, err)
	require.Equal(t, "OggSvoice bytes", string(data))

	require.Equal(t, 1, countRows(ctx, t, f.pool, `SELECT count(*) FROM jobs WHERE meeting_id = $1`, res.ID))
	var status string
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT status FROM jobs WHERE meeting_id = $1`, res.ID).Scan(&status))
	require.Equal(t, "created", status)

	histQuery := `SELECT count(*) FROM job_status_history h JOIN jobs j ON j.id = h.job_id WHERE j.meeting_id = $1`
	require.Equal(t, 1, countRows(ctx, t, f.pool, histQuery, res.ID))
	var fromStatus *string
	var toStatus string
	err = f.pool.QueryRow(
		ctx,
		`SELECT h.from_status, h.to_status FROM job_status_history h JOIN jobs j ON j.id = h.job_id WHERE j.meeting_id = $1`,
		res.ID,
	).Scan(&fromStatus, &toStatus)
	require.NoError(t, err)
	require.Nil(t, fromStatus)
	require.Equal(t, "created", toStatus)

	require.NoError(t, os.WriteFile(filepath.Join(f.sampleDir, "standup.ogg"), []byte("OggSsample audio"), 0o600))
	sampleRes, err := f.upload.UploadSample(ctx, user.ID, "standup.ogg", "load-1")
	require.NoError(t, err)
	var sampleName string
	require.NoError(
		t,
		f.pool.QueryRow(ctx, `SELECT source_name FROM meetings WHERE id = $1`, sampleRes.ID).Scan(&sampleName),
	)
	require.Equal(t, "standup.ogg", sampleName)
	require.NoError(t, os.Rename(filepath.Join(f.sampleDir, "standup.ogg"), filepath.Join(f.sampleDir, "renamed.ogg")))
	replayed, err := f.upload.UploadSample(ctx, user.ID, "standup.ogg", "load-1")
	require.NoError(t, err)
	require.Equal(t, sampleRes.ID, replayed.ID)
	require.Equal(t, dupWorkers, f.signal.wakes)
	_, err = f.upload.UploadSample(ctx, user.ID, "standup.ogg", "load-2")
	require.ErrorIs(t, err, domain.ErrFileNotFound)
	distinct, err := f.upload.UploadSample(ctx, user.ID, "renamed.ogg", "load-2")
	require.NoError(t, err)
	require.NotEqual(t, sampleRes.ID, distinct.ID)
}

func TestIntakeConcurrentDuplicate(t *testing.T) {
	f := newIntakeFixture(t)
	ctx := t.Context()
	user, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "tg-dup")
	require.NoError(t, err)

	results := make([]usecase.UploadResult, dupWorkers)
	errs := make([]error, dupWorkers)
	var wg sync.WaitGroup
	for i := range dupWorkers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = f.upload.UploadMeeting(ctx, user.ID, usecase.UploadInput{
				Format: "ogg", SourceEventID: "evt-dup", Content: strings.NewReader("OggSdup data"),
			})
		}(i)
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.NotZero(t, results[0].ID)
	require.Equal(t, results[0].ID, results[1].ID)

	meetingQuery := `SELECT count(*) FROM meetings WHERE user_id = $1 AND source_event_id = 'evt-dup'`
	require.Equal(t, 1, countRows(ctx, t, f.pool, meetingQuery, user.ID))
	jobQuery := `SELECT count(*) FROM jobs j JOIN meetings m ON m.id = j.meeting_id
		WHERE m.user_id = $1 AND m.source_event_id = 'evt-dup'`
	require.Equal(t, 1, countRows(ctx, t, f.pool, jobQuery, user.ID))
	histQuery := `SELECT count(*) FROM job_status_history h
		JOIN jobs j ON j.id = h.job_id JOIN meetings m ON m.id = j.meeting_id
		WHERE m.user_id = $1 AND m.source_event_id = 'evt-dup'`
	require.Equal(t, 1, countRows(ctx, t, f.pool, histQuery, user.ID))

	entries, err := os.ReadDir(f.fileDir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "winner file kept, loser file removed")
	require.Equal(t, 1, f.signal.wakes)
}

func TestRedeliveryAfterDeleteAndPurge(t *testing.T) {
	f := newIntakeFixture(t)
	ctx := t.Context()
	user, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "tg-reg")
	require.NoError(t, err)
	in := func() usecase.UploadInput {
		return usecase.UploadInput{Format: "ogg", SourceEventID: "evt-reg", Content: strings.NewReader("OggSreg data")}
	}
	first, err := f.upload.UploadMeeting(ctx, user.ID, in())
	require.NoError(t, err)

	again, err := f.upload.UploadMeeting(ctx, user.ID, in())
	require.NoError(t, err)
	require.Equal(t, first.ID, again.ID)
	require.Equal(t, domain.StatusCreated, again.Status)

	require.NoError(t, usecase.NewDeleteMeeting(postgres.NewMeetingRepository(f.pool), postgres.NewTxManager(f.pool)).
		DeleteMeeting(ctx, user.ID, first.ID))
	deleted, err := f.upload.UploadMeeting(ctx, user.ID, in())
	require.ErrorIs(t, err, domain.ErrEventDeleted)
	require.Equal(t, first.ID, deleted.ID)
	require.Zero(t, countRows(ctx, t, f.pool, `SELECT count(*) FROM meetings WHERE user_id = $1`, user.ID))

	purged, err := postgres.NewProcessedEventRepository(f.pool).PurgeProcessedEvents(ctx, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, purged)
	fresh, err := f.upload.UploadMeeting(ctx, user.ID, in())
	require.NoError(t, err)
	require.NotEqual(t, first.ID, fresh.ID)
}

func TestIntakeIndependentUploads(t *testing.T) {
	f := newIntakeFixture(t)
	ctx := t.Context()
	userA, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "same-id")
	require.NoError(t, err)
	userB, err := f.users.RegisterUser(ctx, domain.PlatformVK, "same-id")
	require.NoError(t, err)
	require.NotEqual(t, userA.ID, userB.ID)

	resA, err := f.upload.UploadMeeting(ctx, userA.ID, usecase.UploadInput{
		Format: "ogg", SourceEventID: "evt-x", Content: strings.NewReader("OggSa"),
	})
	require.NoError(t, err)
	resB, err := f.upload.UploadMeeting(ctx, userB.ID, usecase.UploadInput{
		Format: "ogg", SourceEventID: "evt-x", Content: strings.NewReader("OggSb"),
	})
	require.NoError(t, err)
	require.NotEqual(t, resA.ID, resB.ID, "same event from different owners creates separate meetings")

	first, err := f.upload.UploadMeeting(
		ctx,
		userA.ID,
		usecase.UploadInput{Format: "ogg", Content: strings.NewReader("OggS1")},
	)
	require.NoError(t, err)
	second, err := f.upload.UploadMeeting(
		ctx,
		userA.ID,
		usecase.UploadInput{Format: "ogg", Content: strings.NewReader("OggS2")},
	)
	require.NoError(t, err)
	require.NotEqual(t, first.ID, second.ID, "uploads without event id are independent")
}

func TestIntakeRollback(t *testing.T) {
	pool := startMigratedPool(t)
	fileDir := t.TempDir()
	signal := &intakeSignal{}
	policy := domain.NewUploadPolicy([]string{"ogg"}, intakeMaxSize)
	upload := usecase.NewUploadUseCase(policy,
		filestore.NewLocalFileStore(fileDir),
		samples.NewLocalSampleSource(t.TempDir()),
		postgres.NewMeetingRepository(pool),
		&failingJobRepo{inner: postgres.NewJobRepository(pool)},
		postgres.NewTxManager(pool),
		signal, nil)
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
	ctx := t.Context()
	user, err := users.RegisterUser(ctx, domain.PlatformTelegram, "tg-rollback")
	require.NoError(t, err)

	_, err = upload.UploadMeeting(
		ctx,
		user.ID,
		usecase.UploadInput{Format: "ogg", Content: strings.NewReader("OggSrollback data")},
	)
	require.Error(t, err)

	require.Equal(t, 0, countRows(ctx, t, pool, `SELECT count(*) FROM meetings WHERE user_id = $1`, user.ID))
	require.Equal(t, 0, countRows(ctx, t, pool, `SELECT count(*) FROM jobs`, nil))
	require.Equal(t, 0, countRows(ctx, t, pool, `SELECT count(*) FROM job_status_history`, nil))
	entries, err := os.ReadDir(fileDir)
	require.NoError(t, err)
	require.Empty(t, entries, "file must be compensated after rollback")
	require.Equal(t, 0, signal.wakes)
}

// beforeCommitJobs проверяет фактические пути коммита pgx после записи задачи.
type beforeCommitJobs struct {
	inner        usecase.JobRepository
	beforeCommit func(context.Context, int64, int64)
}

func (r beforeCommitJobs) Create(ctx context.Context, owner, meetingID int64) (domain.Job, error) {
	job, err := r.inner.Create(ctx, owner, meetingID)
	if err == nil {
		r.beforeCommit(ctx, owner, meetingID)
	}
	return job, err
}

func (r beforeCommitJobs) Claim(ctx context.Context, limit int, lease time.Duration) ([]domain.Job, error) {
	return r.inner.Claim(ctx, limit, lease)
}

func (r beforeCommitJobs) Extend(ctx context.Context, id, claimID int64, lease time.Duration) error {
	return r.inner.Extend(ctx, id, claimID, lease)
}

func (r beforeCommitJobs) Transition(
	ctx context.Context, id, claimID int64, from, to domain.JobStatus, opts usecase.TransitionOpts,
) error {
	return r.inner.Transition(ctx, id, claimID, from, to, opts)
}

func (r beforeCommitJobs) Requeue(ctx context.Context, owner, id int64) (domain.JobStatus, error) {
	return r.inner.Requeue(ctx, owner, id)
}

func (r beforeCommitJobs) ReleaseExpired(ctx context.Context, policy domain.RecoveryPolicy) (usecase.Released, error) {
	return r.inner.ReleaseExpired(ctx, policy)
}

func TestCommitNotAppliedRemovesRecording(t *testing.T) {
	f := newIntakeFixture(t)
	user, err := f.users.RegisterUser(t.Context(), domain.PlatformTelegram, "commit-failure")
	require.NoError(t, err)
	jobs := postgres.NewJobRepository(f.pool)
	for _, reason := range []string{"cancelled before send", "server rolled back"} {
		t.Run(reason, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := context.Canceled
			hook := func(_ context.Context, _, _ int64) { cancel() }
			if reason == "server rolled back" {
				want = pgx.ErrTxCommitRollback
				hook = func(txCtx context.Context, owner, meetingID int64) {
					_, insertErr := jobs.Create(txCtx, owner, meetingID)
					require.Error(t, insertErr)
				}
			}
			upload := usecase.NewUploadUseCase(
				domain.NewUploadPolicy([]string{"ogg"}, intakeMaxSize),
				filestore.NewLocalFileStore(f.fileDir),
				samples.NewLocalSampleSource(f.sampleDir),
				postgres.NewMeetingRepository(f.pool),
				beforeCommitJobs{inner: jobs, beforeCommit: hook},
				postgres.NewTxManager(f.pool),
				f.signal, nil,
			)
			res, uploadErr := upload.UploadMeeting(ctx, user.ID, usecase.UploadInput{
				Format: "ogg", Content: strings.NewReader("OggSvoice"),
			})
			require.ErrorIs(t, uploadErr, want)
			require.NotErrorIs(t, uploadErr, usecase.ErrCommitUncertain)
			require.Zero(t, res.ID)
			entries, readErr := os.ReadDir(f.fileDir)
			require.NoError(t, readErr)
			require.Empty(t, entries)
			const meetingsQuery = `SELECT count(*) FROM meetings WHERE user_id = $1`
			require.Zero(t, countRows(t.Context(), t, f.pool, meetingsQuery, user.ID))
			require.Zero(t, f.signal.wakes)
		})
	}
}

func countRows(ctx context.Context, t *testing.T, pool *pgxpool.Pool, query string, arg any) int {
	t.Helper()
	var n int
	if arg == nil {
		require.NoError(t, pool.QueryRow(ctx, query).Scan(&n))
		return n
	}
	require.NoError(t, pool.QueryRow(ctx, query, arg).Scan(&n))
	return n
}

func (f *failingJobRepo) Stats(ctx context.Context) (usecase.QueueStats, error) {
	return f.inner.Stats(ctx)
}

func (r beforeCommitJobs) Stats(ctx context.Context) (usecase.QueueStats, error) {
	return r.inner.Stats(ctx)
}

func TestPurgeReleasesLiveEvent(t *testing.T) {
	f := newIntakeFixture(t)
	ctx := t.Context()
	u, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "live")
	require.NoError(t, err)
	upload := func() int64 {
		res, uploadErr := f.upload.UploadMeeting(
			ctx,
			u.ID,
			usecase.UploadInput{Format: "ogg", SourceEventID: "evt", Content: strings.NewReader("OggSdata")},
		)
		require.NoError(t, uploadErr)
		return res.ID
	}
	first := upload()
	n, err := postgres.NewProcessedEventRepository(f.pool).PurgeProcessedEvents(ctx, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	second := upload()
	require.NotEqual(t, first, second)
	require.Equal(t, second, upload())
	require.Equal(t, 2, countRows(ctx, t, f.pool, `SELECT count(*) FROM meetings WHERE user_id=$1`, u.ID))
}
