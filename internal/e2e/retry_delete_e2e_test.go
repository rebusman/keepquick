//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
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

// managedSpeech считает отправки и по запросу удерживает ответ провайдера.
type managedSpeech struct {
	usecase.SpeechRecognizer

	submits  atomic.Int32
	hold     bool
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (s *managedSpeech) Submit(ctx context.Context, ref domain.AudioRef) (usecase.SpeechOperation, error) {
	s.submits.Add(1)
	if s.hold {
		select {
		case s.started <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return usecase.SpeechOperation{}, ctx.Err()
		}
	}
	op, err := s.SpeechRecognizer.Submit(ctx, ref)
	select {
	case s.finished <- struct{}{}:
	default:
	}
	return op, err
}

// managedLLM позволяет уронить суммаризацию временной ошибкой.
type managedLLM struct {
	usecase.LLM

	failSummarize atomic.Bool
}

func (l *managedLLM) Summarize(ctx context.Context, transcript string) (domain.Summary, error) {
	if l.failSummarize.Load() {
		return domain.Summary{}, usecase.ErrUnavailable
	}
	return l.LLM.Summarize(ctx, transcript)
}

// observedResults сигнализирует о попытке сохранить поздний результат.
type observedResults struct {
	usecase.ResultRepository

	saves chan struct{}
}

func (r *observedResults) SaveTranscript(ctx context.Context, id int64, t domain.Transcript) error {
	err := r.ResultRepository.SaveTranscript(ctx, id, t)
	select {
	case r.saves <- struct{}{}:
	default:
	}
	return err
}

type retryDeleteEnv struct {
	h       *command.Handler
	fixture *e2eFixture
	speech  *managedSpeech
	llm     *managedLLM
	saves   chan struct{}
}

func retryDeleteFixture(t *testing.T, pool *pgxpool.Pool, hold bool) *retryDeleteEnv {
	t.Helper()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	speech := &managedSpeech{
		SpeechRecognizer: speechmock.New(testdata, 0), hold: hold,
		started: make(chan struct{}, 1), release: make(chan struct{}), finished: make(chan struct{}, 1),
	}
	llm := &managedLLM{LLM: llmmock.New(0)}
	results := &observedResults{ResultRepository: postgres.NewResultRepository(pool), saves: make(chan struct{}, 1)}
	process := usecase.NewProcessJob(jobs, results, speech, llm, tx, 20*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, time.Second, time.Minute),
		usecase.WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 1, BaseDelay: time.Second, MaxDelay: time.Second,
		}, func() float64 { return 0.5 }))
	w := worker.New(usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{}), process, worker.Options{
		Count: 1, PollInterval: 20 * time.Millisecond, Lease: 10 * time.Second, StepTimeout: 20 * time.Second,
	})
	files := filestore.NewLocalFileStore(t.TempDir())
	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 2048), files,
		samples.NewLocalSampleSource(testdata), postgres.NewMeetingRepository(pool), jobs, tx, w, nil,
	)
	reader := postgres.NewMeetingReader(pool, time.Second)
	queries := usecase.NewMeetingQueries(reader, 10)
	search := usecase.NewMeetingSearcher(reader, 10)
	chats := usecase.NewChatUseCase(reader, reader, llmmock.New(0),
		postgres.NewChatRepository(pool, time.Second), 12000, 5*time.Second)
	manager := botManager{
		retry:  usecase.NewRetryMeeting(jobs, tx, w),
		delete: usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx),
	}
	h := command.New(
		users,
		upload,
		queries,
		search,
		chats,
		manager,
		command.Options{Formats: []string{"ogg"}, MaxBytes: 2048},
	)
	return &retryDeleteEnv{
		h:       h,
		fixture: &e2eFixture{pool: pool, worker: w},
		speech:  speech,
		llm:     llm,
		saves:   results.saves,
	}
}

func TestRetryDeleteThroughPlatforms(t *testing.T) {
	pool := startMigratedPool(t)
	for _, platform := range []struct {
		name  string
		input func(*testing.T, *botAPI, *command.Handler) botInput
	}{
		{"Telegram", telegramInput},
		{"VK", vkInput},
	} {
		t.Run(platform.name, func(t *testing.T) {
			env := retryDeleteFixture(t, pool, false)
			api := newBotAPI(t)
			accept := platform.input(t, api, env.h)
			env.fixture.runWorker(t)

			env.llm.failSummarize.Store(true)
			require.NoError(t, accept(77, 1, "load testdata/standup.ogg", false))
			id := admittedID(t, api.last(t, 77))
			env.fixture.waitStatus(t, id, domain.StatusFailed)

			require.NoError(t, accept(88, 2, fmt.Sprintf("retry %d", id), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id), api.last(t, 88).text)
			require.NoError(t, accept(88, 3, fmt.Sprintf("delete %d", id), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id), api.last(t, 88).text)
			require.NoError(t, accept(88, 4, fmt.Sprintf("delete %d", id+1000), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id+1000), api.last(t, 88).text)
			env.fixture.waitStatus(t, id, domain.StatusFailed)

			env.llm.failSummarize.Store(false)
			require.NoError(t, accept(77, 5, fmt.Sprintf("retry %d", id), false))
			require.Contains(t, api.last(t, 77).text, fmt.Sprintf("Повтор обработки встречи #%d", id))
			env.fixture.waitStatus(t, id, domain.StatusCompleted)
			require.EqualValues(t, 1, env.speech.submits.Load(), "speech не вызывается повторно")

			require.NoError(t, accept(77, 6, fmt.Sprintf("retry %d", id), false))
			require.Equal(t, "Встреча уже обработана", api.last(t, 77).text)

			require.NoError(t, accept(77, 7, "load testdata/standup.ogg", false))
			id2 := admittedID(t, api.last(t, 77))
			env.fixture.waitStatus(t, id2, domain.StatusCompleted)
			_, err := pool.Exec(t.Context(),
				`UPDATE transcripts SET text='К релизу готовим отчёт и план выката' WHERE meeting_id=$1`, id2)
			require.NoError(t, err)
			require.NoError(t, accept(77, 8, "find релиз", false))
			require.Contains(t, api.last(t, 77).text, fmt.Sprintf("#%d", id2))

			require.NoError(t, accept(77, 9, fmt.Sprintf("delete %d", id2), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d удалена. Очистка аудиофайла выполняется в фоне", id2),
				api.last(t, 77).text)
			require.NoError(t, accept(77, 10, fmt.Sprintf("get %d", id2), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id2), api.last(t, 77).text)
			require.NoError(t, accept(77, 11, fmt.Sprintf("status %d", id2), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id2), api.last(t, 77).text)
			require.NoError(t, accept(77, 12, "find релиз", false))
			require.NotContains(t, api.last(t, 77).text, fmt.Sprintf("#%d", id2))
			require.NoError(t, accept(77, 13, "list", false))
			require.NotContains(t, api.last(t, 77).text, fmt.Sprintf("#%d", id2))
			require.NoError(t, accept(77, 14, fmt.Sprintf("delete %d", id2), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id2), api.last(t, 77).text)

			var cleanupJobs int
			require.NoError(t, pool.QueryRow(t.Context(),
				`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, id2).Scan(&cleanupJobs))
			require.Equal(t, 1, cleanupJobs, "задание очистки сохранено вместе с удалением")
		})
	}
}

func TestDeleteDuringProcessingThroughPlatforms(t *testing.T) {
	pool := startMigratedPool(t)
	for _, platform := range []struct {
		name  string
		input func(*testing.T, *botAPI, *command.Handler) botInput
	}{
		{"Telegram", telegramInput},
		{"VK", vkInput},
	} {
		t.Run(platform.name, func(t *testing.T) {
			env := retryDeleteFixture(t, pool, true)
			api := newBotAPI(t)
			accept := platform.input(t, api, env.h)
			env.fixture.runWorker(t)

			require.NoError(t, accept(77, 1, "load testdata/standup.ogg", false))
			id := admittedID(t, api.last(t, 77))
			select {
			case <-env.speech.started:
			case <-time.After(5 * time.Second):
				t.Fatal("speech did not start")
			}
			env.fixture.waitStatus(t, id, domain.StatusProcessing)

			require.NoError(t, accept(77, 2, fmt.Sprintf("retry %d", id), false))
			require.Equal(t, "Встреча уже обрабатывается", api.last(t, 77).text)
			require.NoError(t, accept(88, 3, fmt.Sprintf("delete %d", id), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id), api.last(t, 88).text)

			require.NoError(t, accept(77, 4, fmt.Sprintf("delete %d", id), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d удалена. Очистка аудиофайла выполняется в фоне", id),
				api.last(t, 77).text)
			close(env.speech.release)
			select {
			case <-env.saves:
			case <-time.After(5 * time.Second):
				t.Fatal("late result was not attempted")
			}

			for _, query := range []string{
				`SELECT count(*) FROM meetings WHERE id = $1`,
				`SELECT count(*) FROM jobs WHERE meeting_id = $1`,
				`SELECT count(*) FROM transcripts WHERE meeting_id = $1`,
				`SELECT count(*) FROM summaries WHERE meeting_id = $1`,
			} {
				var n int
				require.NoError(t, pool.QueryRow(t.Context(), query, id).Scan(&n))
				require.Zero(t, n, "встреча не восстанавливается: %s", query)
			}
			require.NoError(t, accept(77, 5, fmt.Sprintf("status %d", id), false))
			require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id), api.last(t, 77).text)
		})
	}
}
