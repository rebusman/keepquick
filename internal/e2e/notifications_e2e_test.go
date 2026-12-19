//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/filestore"
	llmmock "keepquick/internal/adapter/llm/mock"
	"keepquick/internal/adapter/notifier"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	speechmock "keepquick/internal/adapter/speech/mock"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

// asyncSpeech имитирует асинхронное распознавание: операция завершается только
// после заданного числа опросов, задача между опросами возвращается в очередь.
type asyncSpeech struct {
	usecase.SpeechRecognizer

	mu              sync.Mutex
	done            map[string]bool
	polls           atomic.Int32
	pollsBeforeDone int32
}

func (s *asyncSpeech) Submit(ctx context.Context, ref domain.AudioRef) (usecase.SpeechOperation, error) {
	op, err := s.SpeechRecognizer.Submit(ctx, ref)
	if err != nil {
		return op, err
	}
	s.mu.Lock()
	s.done[op.ID] = false
	s.mu.Unlock()
	return usecase.SpeechOperation{ID: op.ID, Completed: false}, nil
}

func (s *asyncSpeech) Status(_ context.Context, op string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.polls.Add(1) >= s.pollsBeforeDone {
		s.done[op] = true
	}
	return s.done[op], nil
}

type notifyOptions struct {
	holdSpeech  bool
	asyncPolls  int32
	recoveryMax int64
	logger      *slog.Logger
}

type notifyEnv struct {
	h       *command.Handler
	fixture *e2eFixture
	speech  *managedSpeech
	async   *asyncSpeech
	llm     *managedLLM
	notify  *notifier.Notifier
	queue   *usecase.JobQueue
	saves   chan struct{}
}

func notifyFixture(t *testing.T, pool *pgxpool.Pool, opts notifyOptions) *notifyEnv {
	t.Helper()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	speech := &managedSpeech{
		SpeechRecognizer: speechmock.New(testdata, 0), hold: opts.holdSpeech,
		started: make(chan struct{}, 1), release: make(chan struct{}), finished: make(chan struct{}, 1),
	}
	var recognizer usecase.SpeechRecognizer = speech
	var async *asyncSpeech
	if opts.asyncPolls > 0 {
		async = &asyncSpeech{SpeechRecognizer: speech, done: make(map[string]bool), pollsBeforeDone: opts.asyncPolls}
		recognizer = async
	}
	llm := &managedLLM{LLM: llmmock.New(0)}
	results := &observedResults{ResultRepository: postgres.NewResultRepository(pool), saves: make(chan struct{}, 1)}
	notify := notifier.New(opts.logger)
	process := usecase.NewProcessJob(jobs, results, recognizer, llm, tx, 20*time.Second, 5*time.Second,
		usecase.WithSpeechPolling(system.Clock{}, 20*time.Millisecond, time.Minute),
		usecase.WithProviderRetries(domain.RetryPolicy{
			MaxAttempts: 1, BaseDelay: 20 * time.Millisecond, MaxDelay: 20 * time.Millisecond,
		}, func() float64 { return 0.5 }),
		usecase.WithNotifier(notify, 5*time.Second))
	queue := usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{MaxReturns: opts.recoveryMax},
		usecase.WithQueueNotifier(notify, 5*time.Second))
	w := worker.New(queue, process, worker.Options{
		Count: 1, PollInterval: 20 * time.Millisecond, Lease: 10 * time.Second, StepTimeout: 20 * time.Second,
	})
	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 2048), filestore.NewLocalFileStore(t.TempDir()),
		samples.NewLocalSampleSource(testdata), postgres.NewMeetingRepository(pool), jobs, tx, w, nil,
	)
	reader := postgres.NewMeetingReader(pool, time.Second)
	h := command.New(
		users,
		upload,
		usecase.NewMeetingQueries(reader, 10),
		usecase.NewMeetingSearcher(reader, 10),
		usecase.NewChatUseCase(reader, reader, llmmock.New(0),
			postgres.NewChatRepository(pool, time.Second), 12000, 5*time.Second),
		botManager{
			retry:  usecase.NewRetryMeeting(jobs, tx, w),
			delete: usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx),
		},
		command.Options{Formats: []string{"ogg"}, MaxBytes: 2048},
	)
	return &notifyEnv{
		h:       h,
		fixture: &e2eFixture{pool: pool, worker: w},
		speech:  speech,
		async:   async,
		llm:     llm,
		notify:  notify,
		queue:   queue,
		saves:   results.saves,
	}
}

// registerBothPlatforms подключает отправители обоих транспортов до запуска воркера.
func registerBothPlatforms(t *testing.T, env *notifyEnv, api *botAPI) {
	t.Helper()
	env.notify.Register(domain.PlatformTelegram, telegramBot(t, api, env.h))
	env.notify.Register(domain.PlatformVK, vkBot(t, api, env.h))
}

func countContaining(replies []botReply, substr string) int {
	n := 0
	for _, reply := range replies {
		if strings.Contains(reply.text, substr) {
			n++
		}
	}
	return n
}

func waitNotification(t *testing.T, api *botAPI, owner int64, substr string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return countContaining(api.repliesFor(owner), substr) > 0
	}, 5*time.Second, 20*time.Millisecond, "user %d did not receive notification %q", owner, substr)
}

func TestNotificationDelivery(t *testing.T) {
	pool := startMigratedPool(t)

	t.Run("started then completed on both platforms", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		acceptTG := telegramInput(t, api, env.h)
		acceptVK := vkInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, acceptTG(77, 1, "load testdata/standup.ogg", false))
		tgID := admittedID(t, api.last(t, 77))
		require.NoError(t, acceptVK(88, 1, "load testdata/standup.ogg", false))
		vkID := admittedID(t, api.last(t, 88))
		env.fixture.waitStatus(t, tgID, domain.StatusCompleted)
		env.fixture.waitStatus(t, vkID, domain.StatusCompleted)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d обработана", tgID))
		waitNotification(t, api, 88, fmt.Sprintf("Встреча #%d обработана", vkID))

		tgReplies := api.repliesFor(77)
		require.Equal(t, 1, countContaining(tgReplies, fmt.Sprintf("Встреча #%d взята в обработку", tgID)))
		completed := fmt.Sprintf("Встреча #%d обработана", tgID)
		require.Equal(t, 1, countContaining(tgReplies, completed))
		require.Contains(t, tgReplies[len(tgReplies)-1].text, "Подготовленная выжимка")
		startedIdx, completedIdx := -1, -1
		for i, reply := range tgReplies {
			if strings.Contains(reply.text, "взята в обработку") {
				startedIdx = i
			}
			if strings.Contains(reply.text, completed) {
				completedIdx = i
			}
		}
		require.Less(t, startedIdx, completedIdx, "started must precede completed")

		vkReplies := api.repliesFor(88)
		require.Equal(t, 1, countContaining(vkReplies, fmt.Sprintf("Встреча #%d взята в обработку", vkID)))
		require.Equal(t, 1, countContaining(vkReplies, fmt.Sprintf("Встреча #%d обработана", vkID)))
	})

	t.Run("empty recording explains no speech", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(77, 10, "load testdata/silence.ogg", false))
		id := admittedID(t, api.last(t, 77))
		env.fixture.waitStatus(t, id, domain.StatusCompleted)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d обработана", id))
		require.Contains(t, api.last(t, 77).text, domain.NoSpeechText)
	})

	t.Run("failed after fail file carries reason and retry hint", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(77, 20, "load testdata/fail_unavailable.ogg", false))
		id := admittedID(t, api.last(t, 77))
		env.fixture.waitStatus(t, id, domain.StatusFailed)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d не обработана", id))
		text := api.last(t, 77).text
		require.Contains(t, text, "Сервис обработки временно недоступен.")
		require.Contains(t, text, fmt.Sprintf("Повторить: retry %d", id))
		require.Zero(t, countContaining(api.repliesFor(77), fmt.Sprintf("Встреча #%d обработана", id)))
	})

	t.Run("retry after failed gives first completed without new started", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		env.llm.failSummarize.Store(true)
		require.NoError(t, accept(77, 30, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 77))
		env.fixture.waitStatus(t, id, domain.StatusFailed)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d не обработана", id))

		env.llm.failSummarize.Store(false)
		require.NoError(t, accept(77, 31, fmt.Sprintf("retry %d", id), false))
		env.fixture.waitStatus(t, id, domain.StatusCompleted)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d обработана", id))

		replies := api.repliesFor(77)
		require.Equal(t, 1, countContaining(replies, fmt.Sprintf("Встреча #%d взята в обработку", id)),
			"manual retry must not repeat the started notification")
		require.Equal(t, 1, countContaining(replies, fmt.Sprintf("Встреча #%d не обработана", id)))
		require.Equal(t, 1, countContaining(replies, fmt.Sprintf("Встреча #%d обработана", id)))
	})

	t.Run("retry repeats failed notification", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		env.llm.failSummarize.Store(true)
		require.NoError(t, accept(77, 32, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 77))
		env.fixture.waitStatus(t, id, domain.StatusFailed)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d не обработана", id))

		require.NoError(t, accept(77, 33, fmt.Sprintf("retry %d", id), false))
		env.fixture.waitStatus(t, id, domain.StatusFailed)
		require.Eventually(t, func() bool {
			return countContaining(api.repliesFor(77), fmt.Sprintf("Встреча #%d не обработана", id)) == 2
		}, 5*time.Second, 20*time.Millisecond, "retry must repeat the failed notification")

		replies := api.repliesFor(77)
		require.Equal(t, 1, countContaining(replies, fmt.Sprintf("Встреча #%d взята в обработку", id)),
			"manual retry must not repeat the started notification")
		require.Zero(t, countContaining(replies, fmt.Sprintf("Встреча #%d обработана", id)))
	})

	t.Run("delete during provider response sends no completed", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{holdSpeech: true})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(77, 40, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 77))
		select {
		case <-env.speech.started:
		case <-time.After(5 * time.Second):
			t.Fatal("speech did not start")
		}
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d взята в обработку", id))
		require.NoError(t, accept(77, 41, fmt.Sprintf("delete %d", id), false))
		require.Contains(t, api.last(t, 77).text, "удалена")
		close(env.speech.release)
		select {
		case <-env.saves:
		case <-time.After(5 * time.Second):
			t.Fatal("late result was not attempted")
		}
		require.Never(t, func() bool {
			return countContaining(api.repliesFor(77), fmt.Sprintf("Встреча #%d обработана", id)) > 0
		}, 300*time.Millisecond, 20*time.Millisecond, "deleted meeting must not receive completed notification")
	})

	t.Run("async speech polls give exactly one started", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{asyncPolls: 3})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		env.fixture.runWorker(t)

		require.NoError(t, accept(77, 50, "load testdata/standup.ogg", false))
		id := admittedID(t, api.last(t, 77))
		env.fixture.waitStatus(t, id, domain.StatusCompleted)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d обработана", id))

		replies := api.repliesFor(77)
		require.Equal(t, 1, countContaining(replies, fmt.Sprintf("Встреча #%d взята в обработку", id)),
			"speech polling re-claims must not repeat the started notification")
		require.GreaterOrEqual(t, env.async.polls.Load(), int32(3))
		var claimID int64
		require.NoError(t, pool.QueryRow(t.Context(),
			`SELECT claim_id FROM jobs WHERE meeting_id = $1`, id).Scan(&claimID))
		require.Greater(t, claimID, int64(1), "polling must re-claim the job")
	})

	t.Run("recovery limit failed notifies once", func(t *testing.T) {
		env := notifyFixture(t, pool, notifyOptions{recoveryMax: 1})
		api := newBotAPI(t)
		registerBothPlatforms(t, env, api)
		accept := telegramInput(t, api, env.h)
		require.NoError(t, accept(77, 1, "help", false))

		ctx := t.Context()
		var meetingID int64
		require.NoError(t, pool.QueryRow(ctx,
			`INSERT INTO meetings (user_id, file_key, mime, size_bytes)
			 VALUES ((SELECT id FROM users WHERE platform = 'telegram' AND external_id = '77'),
			         'recovery-notify-key', 'audio/ogg', 10)
			 RETURNING id`).Scan(&meetingID))
		_, err := pool.Exec(ctx,
			`INSERT INTO jobs (meeting_id, status, claim_id, attempts, recovery_returns, locked_until)
			 VALUES ($1, 'processing', 7, 2, 1, clock_timestamp() - interval '1 minute')`, meetingID)
		require.NoError(t, err)

		returned, err := env.queue.RecoverJobs(ctx)
		require.NoError(t, err)
		require.Zero(t, returned)
		waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d не обработана", meetingID))
		text := api.last(t, 77).text
		require.Contains(t, text, "Превышен лимит восстановлений после сбоев.")
		require.Contains(t, text, fmt.Sprintf("Повторить: retry %d", meetingID))

		returned, err = env.queue.RecoverJobs(ctx)
		require.NoError(t, err)
		require.Zero(t, returned)
		require.Equal(t, 1, countContaining(api.repliesFor(77), fmt.Sprintf("Встреча #%d не обработана", meetingID)),
			"second recovery pass over already failed must not notify again")
	})
}
