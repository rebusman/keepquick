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
	"keepquick/internal/usecase"
)

type countingLLM struct {
	usecase.Answerer

	calls atomic.Int32
}

func (c *countingLLM) Answer(ctx context.Context, question string, docs []usecase.ContextDoc) (string, error) {
	c.calls.Add(1)
	return c.Answerer.Answer(ctx, question, docs)
}

func searchChatFixture(t *testing.T, pool *pgxpool.Pool) (*command.Handler, *e2eFixture, *countingLLM) {
	t.Helper()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
	jobs := postgres.NewJobRepository(pool)
	tx := postgres.NewTxManager(pool)
	llm := &countingLLM{Answerer: llmmock.New(0)}
	process := usecase.NewProcessJob(jobs, postgres.NewResultRepository(pool),
		speechmock.New(testdata, 0), llmmock.New(0), tx, 20*time.Second, 5*time.Second)
	w := worker.New(usecase.NewJobQueue(jobs, tx, domain.RecoveryPolicy{}), process, worker.Options{
		Count: 1, PollInterval: 20 * time.Millisecond, Lease: 10 * time.Second, StepTimeout: 20 * time.Second,
	})
	upload := usecase.NewUploadUseCase(
		domain.NewUploadPolicy([]string{"ogg"}, 2048),
		filestore.NewLocalFileStore(t.TempDir()),
		samples.NewLocalSampleSource(testdata),
		postgres.NewMeetingRepository(pool),
		jobs,
		tx,
		w, nil,
	)
	reader := postgres.NewMeetingReader(pool, time.Second)
	queries := usecase.NewMeetingQueries(reader, 10)
	search := usecase.NewMeetingSearcher(reader, 10)
	chats := usecase.NewChatUseCase(reader, reader, llm,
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
	return h, &e2eFixture{pool: pool, worker: w}, llm
}

func TestSearchChatThroughTelegram(t *testing.T) {
	pool := startMigratedPool(t)
	h, fixture, llm := searchChatFixture(t, pool)
	api := newBotAPI(t)
	accept := telegramInput(t, api, h)
	fixture.runWorker(t)

	require.NoError(t, accept(77, 1, "load testdata/standup.ogg", false))
	alice := admittedID(t, api.last(t, 77))
	require.NoError(t, accept(88, 2, "load testdata/standup.ogg", false))
	bob := admittedID(t, api.last(t, 88))
	fixture.waitStatus(t, alice, domain.StatusCompleted)
	fixture.waitStatus(t, bob, domain.StatusCompleted)

	_, err := pool.Exec(t.Context(),
		`UPDATE transcripts SET text='К релизу готовим отчёт и план выката' WHERE meeting_id=$1`, alice)
	require.NoError(t, err)

	require.NoError(t, accept(77, 3, "find релиз", false))
	reply := api.last(t, 77).text
	require.Contains(t, reply, fmt.Sprintf("#%d", alice))
	require.Contains(t, reply, "«релизу»")
	require.NotContains(t, reply, fmt.Sprintf("#%d", bob))
	require.NoError(t, accept(88, 4, "find релиз", false))
	reply = api.last(t, 88).text
	require.Contains(t, reply, fmt.Sprintf("#%d", bob))
	require.NotContains(t, reply, fmt.Sprintf("#%d", alice))

	require.NoError(t, accept(77, 5, "chat Какой план выката?", false))
	reply = api.last(t, 77).text
	require.Contains(t, reply, "Подготовленный ответ")
	require.Contains(t, reply, fmt.Sprintf("Источники: #%d", alice))
	require.NotContains(t, reply, fmt.Sprintf("#%d", bob))
	require.NoError(t, accept(88, 6, "chat Какой план выката?", false))
	require.Equal(t, "В сохранённых встречах ответа не найдено", api.last(t, 88).text)

	require.NoError(t, accept(77, 7, fmt.Sprintf("chat #%d Кто отвечает за миграцию?", alice), false))
	reply = api.last(t, 77).text
	require.Contains(t, reply, "Подготовленный ответ")
	require.Contains(t, reply, fmt.Sprintf("Источники: #%d", alice))

	before := llm.calls.Load()
	require.NoError(t, accept(77, 8, fmt.Sprintf("chat #%d вопрос", bob), false))
	require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", bob), api.last(t, 77).text)
	require.NoError(t, accept(77, 9, "chat #999999 вопрос", false))
	require.Equal(t, "Встреча #999999 не найдена", api.last(t, 77).text)
	require.NoError(t, accept(99, 10, "chat вопрос без архива", false))
	require.Equal(t, "В сохранённых встречах ответа не найдено", api.last(t, 99).text)
	require.Equal(t, before, llm.calls.Load(), "чужой, отсутствующий ID и пустой архив не вызывают LLM")

	rows, err := pool.Query(t.Context(), `
		SELECT c.meeting_id, c.question FROM chat_messages c
		JOIN users u ON u.id = c.user_id
		WHERE u.platform='telegram' AND u.external_id='77' ORDER BY c.id`)
	require.NoError(t, err)
	defer rows.Close()
	type saved struct {
		meetingID *int64
		question  string
	}
	var history []saved
	for rows.Next() {
		var s saved
		require.NoError(t, rows.Scan(&s.meetingID, &s.question))
		history = append(history, s)
	}
	require.NoError(t, rows.Err())
	require.Len(t, history, 2)
	require.Nil(t, history[0].meetingID)
	require.Equal(t, "Какой план выката?", history[0].question)
	require.NotNil(t, history[1].meetingID)
	require.Equal(t, alice, *history[1].meetingID)
	require.Equal(t, "Кто отвечает за миграцию?", history[1].question)
}
