//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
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
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/config"
	"keepquick/internal/domain"
	"keepquick/internal/infra/logger"
	"keepquick/internal/infra/metrics"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

type synchronizedLogs struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (l *synchronizedLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Write(p)
}

func (l *synchronizedLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.String()
}

type observableLLM struct {
	*llmmock.Client

	fail atomic.Bool
}

func (l *observableLLM) Summarize(ctx context.Context, text string) (domain.Summary, error) {
	if l.fail.Load() {
		return domain.Summary{}, fmt.Errorf("sensitive-provider-body: %w", usecase.ErrUnavailable)
	}
	return l.Client.Summarize(ctx, text)
}

func observabilityFixture(
	t *testing.T,
	pool *pgxpool.Pool,
	log *slog.Logger,
) (*command.Handler, *worker.Worker, *observableLLM, *notifier.Notifier) {
	t.Helper()
	data, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	m := metrics.New()
	speech := m.Speech(speechmock.New(data, 0), "mock", log)
	model := &observableLLM{Client: llmmock.New(0)}
	model.fail.Store(true)
	llm := m.LLM(model, "mock", log)
	notify := notifier.New(log)
	process := usecase.NewProcessJob(
		jobs,
		postgres.NewResultRepository(pool),
		speech,
		llm,
		tx,
		time.Second,
		time.Second,
		usecase.WithProcessLogger(log, system.Clock{}),
		usecase.WithSpeechPolling(system.Clock{}, time.Second, time.Minute),
		usecase.WithProviderRetries(domain.RetryPolicy{MaxAttempts: 1}, func() float64 { return 0 }),
		usecase.WithNotifier(notify, 5*time.Second),
	)
	w := worker.New(usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{},
		usecase.WithQueueNotifier(notify, 5*time.Second)), process, worker.Options{
		Count: 1, PollInterval: time.Hour, Lease: time.Minute, StepTimeout: time.Minute, Logger: log, Metrics: m,
	})
	meetings := postgres.NewMeetingRepository(pool)
	uploads := usecase.NewUploadUseCase(domain.NewUploadPolicy([]string{"ogg"}, 2048),
		filestore.NewLocalFileStore(t.TempDir()), samples.NewLocalSampleSource(data), meetings, jobs, tx, w, log)
	reader := postgres.NewMeetingReader(pool, time.Second)
	h := command.New(usecase.NewUserUseCase(postgres.NewUserRepository(pool), log), uploads,
		usecase.NewMeetingQueries(reader, 10), usecase.NewMeetingSearcher(reader, 10),
		usecase.NewChatUseCase(reader, reader, llm, postgres.NewChatRepository(pool, time.Second), 12000, time.Second),
		botManager{retry: usecase.NewRetryMeeting(jobs, tx, w), delete: usecase.NewDeleteMeeting(meetings, tx)},
		command.Options{Formats: []string{"ogg"}, MaxBytes: 2048, Logger: log})
	return h, w, model, notify
}

func TestObservabilityLogSafety(t *testing.T) {
	pool := startMigratedPool(t)
	var output synchronizedLogs
	log := logger.New(&output, "debug")
	h, w, model, notify := observabilityFixture(t, pool, log)
	api := newBotAPI(t)
	const token = "private-telegram-bot-token"
	bot := telegram.New(h, telegram.Options{
		BaseURL: api.server.URL, Token: token, Client: api.server.Client(), Downloads: api.server.Client(),
		CommandTimeout: time.Second, Logger: log,
	})
	notify.Register(domain.PlatformTelegram, bot)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	dsn := pool.Config().ConnString()
	log.DebugContext(ctx, "config loaded", "config", config.Bots{TelegramToken: token, DatabaseURL: config.Secret(dsn)})
	accept := func(event int64, text string, voice bool) {
		msg := &telegram.Message{Text: text}
		msg.From.ID = 77
		msg.Chat.Type = "private"
		if voice {
			msg.Text = ""
			msg.Voice = &telegram.Attachment{ID: "safe-file-id", MIME: "audio/ogg"}
		}
		require.NoError(t, bot.HandleUpdate(ctx, telegram.Update{ID: event, Message: msg}))
	}
	accept(1, "", true)
	id := admittedID(t, api.last(t, 77))
	fixture := &e2eFixture{pool: pool}
	fixture.waitStatus(t, id, domain.StatusFailed)
	waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d не обработана", id))
	accept(2, fmt.Sprintf("status %d", id), false)
	model.fail.Store(false)
	accept(3, fmt.Sprintf("retry %d", id), false)
	fixture.waitStatus(t, id, domain.StatusCompleted)
	waitNotification(t, api, 77, fmt.Sprintf("Встреча #%d обработана", id))
	accept(4, fmt.Sprintf("get %d", id), false)
	var transcript, summary string
	require.NoError(
		t,
		pool.QueryRow(ctx, `SELECT t.text,s.text FROM transcripts t JOIN summaries s USING(meeting_id) WHERE t.meeting_id=$1`, id).
			Scan(&transcript, &summary),
	)
	require.Contains(t, api.last(t, 77).text, transcript)
	const question = "Каков закрытый план встречи?"
	accept(5, fmt.Sprintf("chat #%d %s", id, question), false)
	accept(6, "find план", false)
	accept(7, fmt.Sprintf("delete %d", id), false)
	require.Contains(t, api.last(t, 77).text, "удалена")
	cancel()
	<-done
	logs := output.String()
	for _, secret := range []string{token, dsn, "/file/bot", "https://api.telegram.org/file", transcript, summary, question, "sensitive-provider-body"} {
		require.NotEmpty(t, secret)
		require.NotContains(t, logs, secret)
	}
	assertLogEvents(t, logs)
}

func assertLogEvents(t *testing.T, logs string) {
	t.Helper()
	events := make(map[string]bool)
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		message, _ := record["msg"].(string)
		events[message] = true
		if message == "provider call" && record["client"] == "speech" {
			require.Contains(t, record, "job_id")
			require.Contains(t, record, "meeting_id")
			require.Contains(t, record, "user_id")
		}
	}
	for _, event := range []string{"user registered", "file received", "job created", "job status changed", "provider call", "provider retry decision", "job failed", "job step finished", "notification sent"} {
		require.True(t, events[event], "missing event %s", event)
	}
}
