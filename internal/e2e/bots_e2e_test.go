//go:build integration

package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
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
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/samples"
	speechmock "keepquick/internal/adapter/speech/mock"
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/adapter/transport/vk"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type blockedSpeech struct {
	usecase.SpeechRecognizer

	started chan struct{}
	release chan struct{}
}

func (s *blockedSpeech) Submit(ctx context.Context, ref domain.AudioRef) (usecase.SpeechOperation, error) {
	s.started <- struct{}{}
	select {
	case <-s.release:
		return s.SpeechRecognizer.Submit(ctx, ref)
	case <-ctx.Done():
		return usecase.SpeechOperation{}, ctx.Err()
	}
}

type botReply struct {
	owner, text, file, randomID string
}

type botAPI struct {
	server     *httptest.Server
	mu         sync.Mutex
	replies    []botReply
	sentRandom map[string]bool
	uploaded   string
	downloads  atomic.Int32
	failSend   atomic.Int32
}

func newBotAPI(t *testing.T) *botAPI {
	t.Helper()
	api := &botAPI{}
	api.server = httptest.NewServer(http.HandlerFunc(api.serve))
	t.Cleanup(api.server.Close)
	return api
}

func (a *botAPI) serve(w http.ResponseWriter, r *http.Request) {
	endpoint := filepath.Base(r.URL.Path)
	switch endpoint {
	case "sample.ogg":
		a.downloads.Add(1)
		_, _ = io.WriteString(w, "OggS-recording")
	case "getFile":
		_, _ = io.WriteString(w, `{"ok":true,"result":{"file_path":"sample.ogg"}}`)
	case "sendMessage", "messages.send":
		a.saveMessage(w, r, endpoint)
	case "sendDocument", "upload":
		a.saveFile(w, r, endpoint)
	case "docs.getMessagesUploadServer":
		_ = json.NewEncoder(w).
			Encode(map[string]any{"response": map[string]string{"upload_url": a.server.URL + "/upload"}})
	case "docs.save":
		_, _ = io.WriteString(w, `{"response":{"doc":{"owner_id":-90,"id":1}}}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (a *botAPI) saveMessage(w http.ResponseWriter, r *http.Request, endpoint string) {
	if endpoint == "messages.send" && a.failSend.Load() > 0 {
		a.failSend.Add(-1)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if r.ParseForm() != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if endpoint == "sendMessage" {
		a.replies = append(a.replies, botReply{owner: r.Form.Get("chat_id"), text: r.Form.Get("text")})
		_, _ = io.WriteString(w, `{"ok":true}`)
		return
	}
	randomID := r.Form.Get("random_id")
	reply := botReply{owner: r.Form.Get("peer_id"), text: r.Form.Get("message"), randomID: randomID}
	if r.Form.Get("attachment") == "doc-90_1" {
		reply.file = a.uploaded
	}
	if randomID != "" {
		if a.sentRandom == nil {
			a.sentRandom = map[string]bool{}
		}
		key := reply.owner + "\x00" + randomID
		if a.sentRandom[key] {
			_, _ = io.WriteString(w, `{"response":1}`)
			return
		}
		a.sentRandom[key] = true
	}
	a.replies = append(a.replies, reply)
	_, _ = io.WriteString(w, `{"response":1}`)
}

func (a *botAPI) saveFile(w http.ResponseWriter, r *http.Request, endpoint string) {
	param := "file"
	if endpoint == "sendDocument" {
		param = "document"
	}
	file, _, err := r.FormFile(param)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	defer file.Close()
	body, err := io.ReadAll(file)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if endpoint == "sendDocument" {
		a.replies = append(a.replies, botReply{owner: r.FormValue("chat_id"), file: string(body)})
		_, _ = io.WriteString(w, `{"ok":true}`)
		return
	}
	a.uploaded = string(body)
	_, _ = io.WriteString(w, `{"file":"local-upload"}`)
}

func (a *botAPI) last(t *testing.T, owner int64) botReply {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, reply := range slices.Backward(a.replies) {
		if reply.owner == strconv.FormatInt(owner, 10) {
			return reply
		}
	}
	t.Fatal("no reply to user ", owner)
	return botReply{}
}

// repliesFor возвращает копию всех ответов пользователю в порядке отправки.
func (a *botAPI) repliesFor(owner int64) []botReply {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []botReply
	for _, reply := range a.replies {
		if reply.owner == strconv.FormatInt(owner, 10) {
			out = append(out, reply)
		}
	}
	return out
}

type botInput func(owner, event int64, input string, voice bool) error

func telegramBot(t *testing.T, api *botAPI, h *command.Handler) *telegram.Bot {
	t.Helper()
	return telegram.New(h, telegram.Options{
		BaseURL: api.server.URL, Token: "local", Client: api.server.Client(), Downloads: api.server.Client(),
		CommandTimeout: 4 * time.Second,
	})
}

func telegramInput(t *testing.T, api *botAPI, h *command.Handler) botInput {
	t.Helper()
	bot := telegramBot(t, api, h)
	return func(owner, event int64, input string, voice bool) error {
		msg := &telegram.Message{Text: input}
		msg.From.ID = owner
		msg.Chat.Type = "private"
		if voice {
			msg.Text, msg.Caption = "", input
			msg.Voice = &telegram.Attachment{ID: "file-id", MIME: "audio/ogg"}
		}
		return bot.HandleUpdate(t.Context(), telegram.Update{ID: event, Message: msg})
	}
}

func vkBot(t *testing.T, api *botAPI, h *command.Handler) *vk.Bot {
	t.Helper()
	return vk.New(h, vk.Options{
		BaseURL: api.server.URL, Token: "local", Secret: "secret", Confirmation: "confirm",
		Client: api.server.Client(), Downloads: api.server.Client(), CommandTimeout: 4 * time.Second,
	})
}

func vkInput(t *testing.T, api *botAPI, h *command.Handler) botInput {
	t.Helper()
	bot := vkBot(t, api, h)
	return func(owner, event int64, input string, voice bool) error {
		msg := map[string]any{"from_id": owner, "peer_id": owner, "text": input}
		if voice {
			msg["attachments"] = []any{
				map[string]any{
					"type":          "audio_message",
					"audio_message": map[string]string{"link_ogg": api.server.URL + "/sample.ogg"},
				},
			}
		}
		payload, err := json.Marshal(map[string]any{
			"type": "message_new", "secret": "secret", "event_id": strconv.FormatInt(event, 10),
			"object": map[string]any{"message": msg},
		})
		if err != nil {
			return fmt.Errorf("encode VK event: %w", err)
		}
		rec := httptest.NewRecorder()
		bot.ServeHTTP(
			rec,
			httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				"/vk/callback",
				strings.NewReader(string(payload)),
			),
		)
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			return fmt.Errorf("VK callback = %d, %q", rec.Code, rec.Body.String())
		}
		return nil
	}
}

func botFixture(t *testing.T, pool *pgxpool.Pool) (*command.Handler, *e2eFixture, *blockedSpeech) {
	t.Helper()
	testdata, err := filepath.Abs("../../testdata")
	require.NoError(t, err)
	users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
	jobs := postgres.NewJobRepository(pool)
	results := postgres.NewResultRepository(pool)
	tx := postgres.NewTxManager(pool)
	speech := &blockedSpeech{
		SpeechRecognizer: speechmock.New(testdata, 0), started: make(chan struct{}, 10), release: make(chan struct{}),
	}
	process := usecase.NewProcessJob(jobs, results, speech, llmmock.New(0), tx, 20*time.Second, 5*time.Second)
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
	queries := usecase.NewMeetingQueries(reader, 1)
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
		command.Options{
			Delivery: usecase.NewCommandDelivery(postgres.NewProcessedEventRepository(pool)),
			Formats:  []string{"ogg"},
			MaxBytes: 2048,
		},
	)
	return h, &e2eFixture{pool: pool, worker: w}, speech
}

// botManager объединяет сценарии управления встречей для общего обработчика команд.
type botManager struct {
	retry  *usecase.RetryMeeting
	delete *usecase.DeleteMeeting
}

func (m botManager) RetryMeeting(ctx context.Context, owner, id int64) (domain.JobStatus, error) {
	return m.retry.RetryMeeting(ctx, owner, id)
}

func (m botManager) DeleteMeeting(ctx context.Context, owner, id int64) error {
	return m.delete.DeleteMeeting(ctx, owner, id)
}

func admittedID(t *testing.T, reply botReply) int64 {
	t.Helper()
	var id int64
	_, err := fmt.Sscanf(reply.text, "Встреча #%d принята", &id)
	require.NoError(t, err)
	return id
}

func testBotFlow(
	t *testing.T,
	pool *pgxpool.Pool,
	newInput func(*testing.T, *botAPI, *command.Handler) botInput,
) int64 {
	t.Helper()
	h, fixture, speech := botFixture(t, pool)
	api := newBotAPI(t)
	accept := newInput(t, api, h)
	fixture.runWorker(t)
	require.NoError(t, accept(77, 1, "help", true))
	first := api.last(t, 77)
	id := admittedID(t, first)
	require.Contains(t, first.text, "created")
	select {
	case <-speech.started:
	case <-time.After(5 * time.Second):
		t.Fatal("speech did not start")
	}
	fixture.waitStatus(t, id, domain.StatusProcessing)
	require.NoError(t, accept(77, 1, "help", true))
	duplicate := api.last(t, 77)
	require.Equal(t, id, admittedID(t, duplicate))
	require.Contains(t, duplicate.text, "processing")
	require.EqualValues(t, 1, api.downloads.Load())
	require.NoError(t, accept(77, 2, "/start", false))
	require.Contains(t, api.last(t, 77).text, "Добро пожаловать")
	require.NoError(t, accept(77, 3, "help", false))
	require.Contains(t, api.last(t, 77).text, "get <id>")
	require.NoError(t, accept(77, 4, fmt.Sprintf("status %d", id), false))
	require.Contains(t, api.last(t, 77).text, "Распознаётся")
	require.NoError(t, accept(77, 5, fmt.Sprintf("get %d", id), false))
	require.Contains(t, api.last(t, 77).text, "Транскрипция ещё не готова")
	require.NoError(t, accept(77, 6, "load testdata/standup.ogg", false))
	sample := admittedID(t, api.last(t, 77))
	require.NotEqual(t, id, sample)
	require.NoError(t, accept(77, 6, "load testdata/standup.ogg", false))
	require.Equal(t, sample, admittedID(t, api.last(t, 77)))
	require.NoError(t, accept(77, 7, "list", false))
	require.Contains(t, api.last(t, 77).text, "Следующая страница: list 2")
	require.NoError(t, accept(77, 8, "list 2", false))
	require.Contains(t, api.last(t, 77).text, fmt.Sprintf("#%d", id))
	require.NoError(t, accept(77, 13, "list 999", false))
	require.Equal(t, "Страница пуста. Последняя страница: list 2", api.last(t, 77).text)
	close(speech.release)
	fixture.waitStatus(t, id, domain.StatusCompleted)
	fixture.waitStatus(t, sample, domain.StatusCompleted)

	transcript := strings.Repeat("ж🙂", 4500)
	_, err := pool.Exec(t.Context(), `UPDATE transcripts SET text=$2 WHERE meeting_id=$1`, id, transcript)
	require.NoError(t, err)
	require.NoError(t, accept(77, 9, fmt.Sprintf("get %d", id), false))
	require.Contains(t, api.last(t, 77).file, transcript)
	require.Contains(t, api.last(t, 77).file, "Подготовленная выжимка")

	replies := make(chan error, 2)
	go func() { replies <- accept(88, 10, fmt.Sprintf("get %d", id), false) }()
	go func() { replies <- accept(77, 11, fmt.Sprintf("status %d", id), false) }()
	require.NoError(t, <-replies)
	require.NoError(t, <-replies)
	require.Contains(t, api.last(t, 77).text, "Готово")
	require.Equal(t, fmt.Sprintf("Встреча #%d не найдена", id), api.last(t, 88).text)
	require.NoError(t, accept(88, 12, "list", false))
	require.Contains(t, api.last(t, 88).text, "У вас пока нет встреч")
	return id
}

func TestBotTransports(t *testing.T) {
	pool := startMigratedPool(t)
	var telegramID, vkID int64
	t.Run("Telegram", func(t *testing.T) { telegramID = testBotFlow(t, pool, telegramInput) })
	t.Run("VK", func(t *testing.T) { vkID = testBotFlow(t, pool, vkInput) })
	require.NotZero(t, telegramID)
	require.NotZero(t, vkID)
	require.NotEqual(t, telegramID, vkID)
	var ownerCount int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(DISTINCT user_id) FROM meetings WHERE id IN ($1,$2)`,
		telegramID, vkID).Scan(&ownerCount))
	require.Equal(t, 2, ownerCount)
}

func TestVKRedeliveryReplaysStoredReply(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	var owner int64
	require.NoError(t, pool.QueryRow(ctx,
		`INSERT INTO users (platform, external_id) VALUES ('vk', '77') RETURNING id`).Scan(&owner))
	var meetingID int64
	require.NoError(t, pool.QueryRow(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'replay-key', 'audio/ogg', 9)
		 RETURNING id`, owner).Scan(&meetingID))

	api := newBotAPI(t)
	h, _, _ := botFixture(t, pool)
	accept := vkInput(t, api, h)
	deleteCmd := fmt.Sprintf("delete %d", meetingID)
	require.NoError(t, accept(77, 12, deleteCmd, false))
	first := api.last(t, 77)
	require.Contains(t, first.text, "удалена")
	require.Len(t, api.repliesFor(77), 1)
	require.NotEmpty(t, first.randomID)

	h2, _, _ := botFixture(t, pool)
	accept2 := vkInput(t, api, h2)
	require.NoError(t, accept2(77, 12, deleteCmd, false))
	require.Len(t, api.repliesFor(77), 1, "replayed reply is deduplicated by random_id")
	require.Equal(t, first.randomID, api.last(t, 77).randomID)
	// Повторное выполнение команды вернуло бы «Встреча #N не найдена»: текст «удалена»
	// доказывает, что доставлен сохранённый ответ, а команда не выполнена заново.
	require.Contains(t, api.last(t, 77).text, "удалена")

	var meetings, cleanups int
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM meetings WHERE user_id = $1`, owner).Scan(&meetings))
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).Scan(&cleanups))
	require.Zero(t, meetings)
	require.Equal(t, 1, cleanups, "redelivery must not queue the cleanup twice")

	require.NoError(t, accept2(88, 12, "help", false))
	require.Len(t, api.repliesFor(88), 1)
}

func TestVKRedeliveryAfterReplyFailure(t *testing.T) {
	pool := startMigratedPool(t)
	api := newBotAPI(t)
	api.failSend.Store(1)
	h, _, _ := botFixture(t, pool)
	bot := vkBot(t, api, h)
	rec := httptest.NewRecorder()
	bot.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/vk/callback",
		strings.NewReader(`{"type":"message_new","secret":"secret","event_id":"21",
			"object":{"message":{"from_id":77,"peer_id":77,"text":"help"}}}`)))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, "transient send failure must not acknowledge the event")
	require.Empty(t, api.repliesFor(77), "failed reply is not recorded")

	accept := vkInput(t, api, h)
	require.NoError(t, accept(77, 21, "help", false))
	replies := api.repliesFor(77)
	require.Len(t, replies, 1)
	require.Contains(t, replies[0].text, "get <id>")
	require.NotEmpty(t, replies[0].randomID)
}
