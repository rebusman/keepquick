//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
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

// longSpeech подменяет текст транскрипции подготовленным длинным текстом.
type longSpeech struct {
	usecase.SpeechRecognizer

	text string
}

func (s longSpeech) Result(ctx context.Context, op string) (domain.Transcript, error) {
	tr, err := s.SpeechRecognizer.Result(ctx, op)
	tr.Text = s.text
	return tr, err
}

// summaryLLM записывает входы Summarize и один раз роняет вызов с номером failCall (с единицы).
type summaryLLM struct {
	usecase.LLM

	mu       sync.Mutex
	inputs   []string
	failCall int
}

func (l *summaryLLM) Summarize(_ context.Context, transcript string) (domain.Summary, error) {
	l.mu.Lock()
	l.inputs = append(l.inputs, transcript)
	fail := l.failCall == len(l.inputs)
	l.mu.Unlock()
	if fail {
		return domain.Summary{}, usecase.ErrUnavailable
	}
	return domain.Summary{Title: "t", Text: "x", Provider: "fake", Model: "fake"}, nil
}

func (l *summaryLLM) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string{}, l.inputs...)
}

type longSummaryEnv struct {
	h       *command.Handler
	fixture *e2eFixture
	llm     *summaryLLM
}

func longSummaryFixture(t *testing.T, pool *pgxpool.Pool, text string, chunk, maxCalls, failCall int) *longSummaryEnv {
	t.Helper()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	speech := longSpeech{SpeechRecognizer: speechmock.New(testdata, 0), text: text}
	llm := &summaryLLM{LLM: llmmock.New(0), failCall: failCall}
	process := usecase.NewProcessJob(jobs, postgres.NewResultRepository(pool), speech, llm, tx,
		20*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, time.Second, time.Minute),
		usecase.WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 3, BaseDelay: 20 * time.Millisecond, MaxDelay: 20 * time.Millisecond,
		}, func() float64 { return 0.5 }),
		usecase.WithChunkedSummarization(chunk, maxCalls))
	w := worker.New(usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{}), process, worker.Options{
		Count: 1, PollInterval: 20 * time.Millisecond, Lease: 10 * time.Second, StepTimeout: 20 * time.Second,
	})
	files := filestore.NewLocalFileStore(t.TempDir())
	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 2048), files,
		samples.NewLocalSampleSource(testdata), postgres.NewMeetingRepository(pool), jobs, tx, w, nil,
	)
	reader := postgres.NewMeetingReader(pool, time.Second)
	chats := usecase.NewChatUseCase(reader, reader, llmmock.New(0),
		postgres.NewChatRepository(pool, time.Second), 12000, 5*time.Second)
	manager := botManager{
		retry:  usecase.NewRetryMeeting(jobs, tx, w),
		delete: usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx),
	}
	h := command.New(usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil), upload,
		usecase.NewMeetingQueries(reader, 10), usecase.NewMeetingSearcher(reader, 10), chats, manager,
		command.Options{Formats: []string{"ogg"}, MaxBytes: 2048})
	return &longSummaryEnv{h: h, fixture: &e2eFixture{pool: pool, worker: w}, llm: llm}
}

func countRows(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}

func TestLongTranscriptSummaryThroughTelegram(t *testing.T) {
	pool := startMigratedPool(t)
	words := func(n int) string { return strings.Repeat("слово ", n) }

	t.Run("long transcript is summarized by parts and folded once", func(t *testing.T) {
		text := words(167)
		env := longSummaryFixture(t, pool, text, 400, 16, 0)
		api := newBotAPI(t)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(71, 1, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 71))
		env.fixture.waitStatus(t, id, domain.StatusCompleted)

		inputs := env.llm.snapshot()
		require.Len(t, inputs, 4, "three parts and one fold")
		require.Equal(t, text, strings.Join(inputs[:3], ""), "parts cover the whole transcript in order")
		for _, part := range inputs[:3] {
			require.LessOrEqual(t, len([]rune(part)), 400)
		}
		for _, mark := range []string{"Часть 1.", "Часть 2.", "Часть 3."} {
			require.Contains(t, inputs[3], mark)
		}
		require.NotContains(t, inputs[3], "Часть 4.")

		var provider, saved string
		require.NoError(t, pool.QueryRow(t.Context(),
			`SELECT s.provider, t.text FROM summaries s JOIN transcripts t USING (meeting_id)
			 WHERE s.meeting_id = $1`, id).Scan(&provider, &saved))
		require.Equal(t, "fake", provider)
		require.Equal(t, text, saved, "the full transcript stays stored")
		require.Equal(t, 0, countRows(t, pool, `SELECT attempts FROM jobs WHERE meeting_id = $1`, id))
	})

	t.Run("transcript beyond the call limit fails without LLM calls", func(t *testing.T) {
		env := longSummaryFixture(t, pool, words(1000), 400, 4, 0)
		api := newBotAPI(t)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(72, 1, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 72))
		env.fixture.waitStatus(t, id, domain.StatusFailed)

		require.Empty(t, env.llm.snapshot(), "the call budget is checked before any LLM call")
		require.Equal(t, 0, countRows(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, id))
		require.Equal(t, 1, countRows(t, pool,
			`SELECT count(*) FROM job_status_history h JOIN jobs j ON j.id = h.job_id
			 WHERE j.meeting_id = $1 AND h.to_status = 'failed' AND h.error_code = $2`,
			id, domain.TranscriptTooLongCode))

		require.NoError(t, accept(72, 2, fmt.Sprintf("status %d", id), false))
		reply := api.last(t, 72).text
		require.Contains(t, reply, "Запись слишком длинная для обработки.")
		require.NotContains(t, reply, domain.TranscriptTooLongCode)
	})

	t.Run("failure on a part is retried by the queue from the first part", func(t *testing.T) {
		text := words(167)
		env := longSummaryFixture(t, pool, text, 400, 16, 2)
		api := newBotAPI(t)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(73, 1, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 73))
		env.fixture.waitStatus(t, id, domain.StatusCompleted)

		inputs := env.llm.snapshot()
		require.Len(t, inputs, 6, "two calls before the failure and a full second pass")
		require.Equal(t, inputs[0], inputs[2], "the retry restarts from the first part")
		require.Equal(t, text, strings.Join(inputs[2:5], ""))
		require.Equal(t, 1, countRows(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, id))
		require.Equal(t, 1, countRows(t, pool, `SELECT attempts FROM jobs WHERE meeting_id = $1`, id))
	})
}
