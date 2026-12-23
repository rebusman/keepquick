//go:build integration

// Package e2e проверяет сквозной путь приёма и обработки с тестовыми провайдерами без внешних API.

package e2e_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"keepquick/internal/adapter/filestore"
	llmmock "keepquick/internal/adapter/llm/mock"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	speechmock "keepquick/internal/adapter/speech/mock"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

const migrationsDir = "../../migrations"

type e2eFixture struct {
	pool     *pgxpool.Pool
	upload   *usecase.UploadUseCase
	users    *usecase.UserUseCase
	worker   *worker.Worker
	testdata string
	fileDir  string
}

func newE2EFixture(t *testing.T) *e2eFixture {
	t.Helper()
	return newE2EFixtureWithProviders(t, nil)
}

func newE2EFixtureWithProviders(
	t *testing.T, build func(*filestore.LocalFileStore) (usecase.SpeechRecognizer, usecase.LLM),
) *e2eFixture {
	t.Helper()
	pool := startMigratedPool(t)
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	fileDir := t.TempDir()

	users := postgres.NewUserRepository(pool)
	meetings := postgres.NewMeetingRepository(pool)
	jobs := postgres.NewJobRepository(pool)
	results := postgres.NewResultRepository(pool)
	tx := postgres.NewTxManager(pool)

	files := filestore.NewLocalFileStore(fileDir)
	var speech usecase.SpeechRecognizer = speechmock.New(testdata, 0)
	var llm usecase.LLM = llmmock.New(0)
	if build != nil {
		speech, llm = build(files)
	}
	process := usecase.NewProcessJob(jobs, results, speech, llm, tx, 5*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, time.Second, time.Minute))
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{})
	w := worker.New(queue, process, worker.Options{
		Count: 2, PollInterval: 20 * time.Millisecond, Lease: 2 * time.Second, StepTimeout: 5 * time.Second,
	})

	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg", "txt", "wav"}, 20<<20),
		files,
		samples.NewLocalSampleSource(testdata),
		meetings, jobs, tx, w, nil,
	)
	return &e2eFixture{
		pool: pool, upload: upload, users: usecase.NewUserUseCase(users, nil),
		worker: w, testdata: testdata, fileDir: fileDir,
	}
}

func (f *e2eFixture) runWorker(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.worker.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (f *e2eFixture) waitStatus(t *testing.T, meetingID int64, want domain.JobStatus) {
	t.Helper()
	require.Eventually(t, func() bool {
		var status string
		err := f.pool.QueryRow(context.Background(),
			`SELECT j.status FROM jobs j WHERE j.meeting_id = $1`, meetingID).Scan(&status)
		return err == nil && domain.JobStatus(status) == want
	}, 10*time.Second, 20*time.Millisecond, "meeting %d did not reach %s", meetingID, want)
}

func TestProcessingFullPath(t *testing.T) {
	f := newE2EFixture(t)
	f.runWorker(t)
	ctx := context.Background()

	user, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "e2e-full")
	require.NoError(t, err)
	res, err := f.upload.UploadSample(ctx, user.ID, "standup.ogg", "")
	require.NoError(t, err)
	require.Equal(t, domain.StatusCreated, res.Status)

	f.waitStatus(t, res.ID, domain.StatusCompleted)

	wantTranscript, err := os.ReadFile(filepath.Join(f.testdata, "standup.txt"))
	require.NoError(t, err)
	var text, provider, model string
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT text, provider, model FROM transcripts WHERE meeting_id = $1`, res.ID).Scan(&text, &provider, &model))
	require.Equal(t, string(wantTranscript), text)
	require.Equal(t, "mock", provider)
	require.Equal(t, "mock", model)

	var summaryProvider string
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT provider FROM summaries WHERE meeting_id = $1`, res.ID).Scan(&summaryProvider))
	require.Equal(t, "mock", summaryProvider)

	var history []string
	rows, err := f.pool.Query(ctx,
		`SELECT h.to_status FROM job_status_history h JOIN jobs j ON j.id = h.job_id
		 WHERE j.meeting_id = $1 ORDER BY h.id`, res.ID)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		history = append(history, s)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"created", "processing", "transcribed", "summarized", "completed"}, history)
}

func TestProcessingSilence(t *testing.T) {
	f := newE2EFixture(t)
	f.runWorker(t)
	ctx := context.Background()

	user, err := f.users.RegisterUser(ctx, domain.PlatformTelegram, "e2e-silence")
	require.NoError(t, err)
	res, err := f.upload.UploadSample(ctx, user.ID, "silence.ogg", "")
	require.NoError(t, err)

	f.waitStatus(t, res.ID, domain.StatusCompleted)

	var text string
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT text FROM transcripts WHERE meeting_id = $1`, res.ID).Scan(&text))
	require.Empty(t, text)

	var summary string
	require.NoError(t, f.pool.QueryRow(ctx,
		`SELECT text FROM summaries WHERE meeting_id = $1`, res.ID).Scan(&summary))
	require.Equal(t, domain.NoSpeechText, summary)
}

func startMigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	container, err := tcpostgres.Run(t.Context(), "postgres:16-alpine",
		tcpostgres.WithDatabase("keepquick"),
		tcpostgres.WithUsername("keepquick"),
		tcpostgres.WithPassword("keepquick"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(container)) })
	connStr, err := container.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)

	db, err := sql.Open("pgx", connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, goose.SetDialect("postgres"))
	require.NoError(t, goose.Up(db, migrationsDir))

	pool, err := pgxpool.New(t.Context(), connStr)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}
