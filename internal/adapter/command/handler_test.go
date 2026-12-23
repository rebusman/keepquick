package command_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type commands struct {
	platform              domain.Platform
	sender, sample, event string
	owner, id, page       int64
	input                 usecase.UploadInput
	upload                usecase.UploadResult
	uploadErr             error
	content               usecase.MeetingContent
	readErr               error
	status                usecase.StatusView
	list                  []usecase.MeetingView
	next                  bool
	lastPage              int64
	searchOwner           int64
	searchQuery           string
	hits                  []usecase.SearchHit
	searchErr             error
	chatOwner, chatMeet   int64
	chatQuestion          string
	chatAnswer            usecase.ChatAnswer
	chatErr               error
	manageOwner, manageID int64
	retryStatus           domain.JobStatus
	retryErr, deleteErr   error
}

func (c *commands) RegisterUser(_ context.Context, p domain.Platform, externalID string) (domain.User, error) {
	c.platform, c.sender = p, externalID
	return domain.User{ID: 17}, nil
}

func (c *commands) UploadMeeting(
	_ context.Context,
	owner int64,
	input usecase.UploadInput,
) (usecase.UploadResult, error) {
	c.owner, c.input = owner, input
	if _, err := io.ReadAll(input.Content); err != nil {
		return usecase.UploadResult{}, err
	}
	return c.upload, c.uploadErr
}

func (c *commands) UploadSample(_ context.Context, owner int64, sample, event string) (usecase.UploadResult, error) {
	c.owner, c.sample, c.event = owner, sample, event
	return c.upload, c.uploadErr
}

func (c *commands) ListMeetings(_ context.Context, owner, page int64) (usecase.MeetingPage, error) {
	c.owner, c.page = owner, page
	return usecase.MeetingPage{Items: c.list, HasNext: c.next, LastPage: c.lastPage}, nil
}

func (c *commands) GetStatus(_ context.Context, owner, id int64) (usecase.StatusView, error) {
	c.owner, c.id = owner, id
	return c.status, c.readErr
}

func (c *commands) GetMeeting(_ context.Context, owner, id int64) (usecase.MeetingContent, error) {
	c.owner, c.id = owner, id
	return c.content, c.readErr
}

func (c *commands) SearchMeetings(_ context.Context, owner int64, query string) ([]usecase.SearchHit, error) {
	c.searchOwner, c.searchQuery = owner, query
	return c.hits, c.searchErr
}

func (c *commands) AskQuestion(
	_ context.Context,
	owner, meetingID int64,
	question string,
) (usecase.ChatAnswer, error) {
	c.chatOwner, c.chatMeet, c.chatQuestion = owner, meetingID, question
	return c.chatAnswer, c.chatErr
}

func (c *commands) RetryMeeting(_ context.Context, owner, id int64) (domain.JobStatus, error) {
	c.manageOwner, c.manageID = owner, id
	return c.retryStatus, c.retryErr
}

func (c *commands) DeleteMeeting(_ context.Context, owner, id int64) error {
	c.manageOwner, c.manageID = owner, id
	return c.deleteErr
}

func call(t *testing.T, h *command.Handler, text string) string {
	t.Helper()
	reply := h.Handle(
		t.Context(),
		command.Request{Platform: domain.PlatformVK, ExternalID: "12", Text: text, SourceEventID: "21"},
	)
	return strings.Join(reply.Parts, "")
}

func TestCommandSyntax(t *testing.T) {
	for _, test := range []struct{ input, want string }{
		{" /HeLP@keepquick_bot ", "Команды:"}, {"help", "Команды:"},
		{"start", "Добро пожаловать"}, {"/unknown", "Неизвестная команда. Введите help"},
		{"свободный текст", "Команды:"}, {"status", "Использование: status <id>"},
		{"get a", "ID встречи должен быть числом"}, {"list 0", "Использование: list [page]"},
		{"get 0", "Использование: get <id>"}, {"load", "Использование: load <path>"},
	} {
		t.Run(test.input, func(t *testing.T) {
			fake := &commands{}
			h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
			require.Contains(t, call(t, h, test.input), test.want)
			require.Equal(t, domain.PlatformVK, fake.platform)
			require.Equal(t, "12", fake.sender)
			require.Zero(t, fake.owner)
		})
	}
}

type recording struct {
	io.Reader

	closed bool
}

func (r *recording) Close() error {
	r.closed = true
	return nil
}

func TestAdmission(t *testing.T) {
	fake := &commands{upload: usecase.UploadResult{ID: 42, Status: domain.StatusCreated}}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{Formats: []string{"ogg"}, MaxBytes: 20})
	require.Equal(t, "Встреча #42 принята\nСтатус: created", call(t, h, "/load testdata/standup.ogg"))
	require.Equal(t, "standup.ogg", fake.sample)
	require.Equal(t, "21", fake.event)
	reader := &recording{Reader: strings.NewReader("audio")}
	reply := h.Handle(t.Context(), command.Request{
		Platform: domain.PlatformTelegram, ExternalID: "12", SourceEventID: "22",
		Attachment: &command.Attachment{Name: "record.ogg", MIME: "audio/ogg", Format: "ogg", Size: 5,
			Open: func(context.Context) (io.ReadCloser, error) { return reader, nil }},
	})
	require.Equal(t, []string{"Встреча #42 принята\nСтатус: created"}, reply.Parts)
	require.True(t, reader.closed)
	require.Equal(t, "record.ogg", fake.input.SourceName)
	require.Equal(t, "22", fake.input.SourceEventID)
	require.EqualValues(t, 17, fake.owner)
	fake.uploadErr = domain.ErrFileNotFound
	require.Contains(t, call(t, h, "load sample.ogg"), "#42 принята")
}

func TestRedeliveryReplies(t *testing.T) {
	fake := &commands{upload: usecase.UploadResult{ID: 42, Status: domain.StatusCompleted}}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{Formats: []string{"ogg"}, MaxBytes: 20})
	require.Equal(t, "Встреча #42 принята\nСтатус: completed", call(t, h, "load sample.ogg"))
	fake.uploadErr = domain.ErrEventDeleted
	result := call(t, h, "load sample.ogg")
	require.Contains(t, result, "уже была обработана")
	require.NotContains(t, result, "принята")
}

func TestAdmissionErrors(t *testing.T) {
	fake := &commands{}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{Formats: []string{"ogg"}, MaxBytes: 20})
	for _, test := range []struct {
		err  error
		want string
	}{
		{domain.ErrUnsupportedFormat, "Поддерживаемые форматы: ogg"}, {domain.ErrFileTooLarge, "Лимит: 20 байт"},
		{domain.ErrEmptyRecording, "Файл пуст"}, {domain.ErrContentMismatch, "не соответствует формату"},
		{domain.ErrFileNotFound, "Файл не найден"}, {usecase.ErrCommitUncertain, "Не удалось выполнить команду"},
	} {
		fake.uploadErr = test.err
		result := call(t, h, "load sample.ogg")
		require.Contains(t, result, test.want)
		require.NotContains(t, result, "принята")
	}
}

func TestQueryReplies(t *testing.T) {
	fake := &commands{}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	require.Contains(t, call(t, h, "list"), "У вас пока нет встреч")
	fake.list, fake.next = []usecase.MeetingView{{ID: 9, Title: "Повестка", Status: domain.StatusCompleted}}, true
	require.Contains(t, call(t, h, "list 2"), "Следующая страница: list 3")
	require.EqualValues(t, 2, fake.page)
	fake.list, fake.next, fake.lastPage = nil, false, 2
	require.Equal(t, "Страница пуста. Последняя страница: list 2", call(t, h, "list 999"))

	now := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	fake.status = usecase.StatusView{
		ID: 42, Status: domain.StatusCreated, CreatedAt: now, ChangedAt: now,
		Attempts: 2, ErrorCode: "provider_unavailable", NextAttempt: &now,
	}
	status := call(t, h, "status 42")
	for _, field := range []string{"Встреча #42", "Создана:", "Статус изменён:", "Причина: Сервис обработки временно недоступен.",
		"Попыток: 2", "Следующая попытка:"} {
		require.Contains(t, status, field)
	}
	fake.status.Status, fake.status.NextAttempt = domain.StatusFailed, nil
	fake.status.ErrorCode = "secret provider detail"
	require.Contains(t, call(t, h, "status 42"), "Причина: Не удалось обработать запись.")
	require.NotContains(t, call(t, h, "status 42"), "secret provider detail")
	fake.status.ErrorCode = domain.RecoveryLimitExceeded
	require.Contains(t, call(t, h, "status 42"), "Превышен лимит восстановлений после сбоев.")
	require.Contains(t, call(t, h, "status 42"), "Попыток: 2")
	fake.status.ErrorCode = "transcript_too_long"
	tooLong := call(t, h, "status 42")
	require.Contains(t, tooLong, "Запись слишком длинная для обработки.")
	require.NotContains(t, tooLong, "transcript_too_long")
	require.Contains(t, call(t, h, "get 42"), "Транскрипция ещё не готова")
	fake.content.Transcript = new("")
	require.NotContains(t, call(t, h, "get 42"), "Транскрипция ещё не готова")
	fake.readErr = domain.ErrNotFound
	require.Equal(t, "Встреча #42 не найдена", call(t, h, "get 42"))
	require.Equal(t, "Встреча #42 не найдена", call(t, h, "status 42"))
}

func TestLongOutput(t *testing.T) {
	value := strings.Repeat("ж🙂", 25)
	fake := &commands{content: usecase.MeetingContent{
		Status:     domain.StatusCompleted,
		Transcript: &value,
		Summary: &domain.Summary{
			Title:       "Заголовок",
			Text:        "Текст",
			KeyPoints:   []string{"ключ"},
			Decisions:   []string{"решение"},
			ActionItems: []string{"задача"},
		},
	}}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	want := call(t, h, "get 42")
	reply := h.Handle(t.Context(), command.Request{Text: "get 42", TextLimit: 80})
	require.Nil(t, reply.File)
	require.GreaterOrEqual(t, len(reply.Parts), 2)
	require.Equal(t, want, strings.Join(reply.Parts, ""))
	reply = h.Handle(t.Context(), command.Request{Text: "get 42", TextLimit: 20})
	require.NotNil(t, reply.File)
	require.Empty(t, reply.Parts)
	require.Equal(t, "meeting-42.txt", reply.File.Name)
	require.Equal(t, want, reply.File.Text)
}

func TestFindChatSyntax(t *testing.T) {
	for _, test := range []struct{ input, want string }{
		{"find", "Использование: find <запрос>"},
		{"chat", "Использование: chat [#<id>] <вопрос>"},
		{"chat #42", "Использование: chat [#<id>] <вопрос>"},
		{"chat #abc вопрос", "ID встречи должен быть числом"},
		{"chat #0 вопрос", "Использование: chat [#<id>] <вопрос>"},
	} {
		t.Run(test.input, func(t *testing.T) {
			fake := &commands{}
			h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
			require.Equal(t, test.want, call(t, h, test.input))
			require.Zero(t, fake.searchOwner)
			require.Zero(t, fake.chatOwner)
		})
	}
	fake := &commands{}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	call(t, h, `/find@keepquick_bot "ротация ключей"`)
	require.Equal(t, `"ротация ключей"`, fake.searchQuery)
	require.EqualValues(t, 17, fake.searchOwner)
	call(t, h, "chat Кто отвечает за миграцию?")
	require.Zero(t, fake.chatMeet)
	require.Equal(t, "Кто отвечает за миграцию?", fake.chatQuestion)
	require.EqualValues(t, 17, fake.chatOwner)
	call(t, h, "chat #42 Кто отвечает за миграцию?")
	require.EqualValues(t, 42, fake.chatMeet)
	require.Equal(t, "Кто отвечает за миграцию?", fake.chatQuestion)
	require.Contains(t, call(t, h, "help"), "find <запрос>")
	require.Contains(t, call(t, h, "help"), "chat [#<id>] <вопрос>")
}

func TestRetryDeleteSyntax(t *testing.T) {
	for _, test := range []struct{ input, want string }{
		{"retry", "Использование: retry <id>"},
		{"delete", "Использование: delete <id>"},
		{"retry abc", "ID встречи должен быть числом"},
		{"delete abc", "ID встречи должен быть числом"},
		{"retry 0", "Использование: retry <id>"},
		{"delete -3", "Использование: delete <id>"},
	} {
		t.Run(test.input, func(t *testing.T) {
			fake := &commands{}
			h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
			require.Equal(t, test.want, call(t, h, test.input))
			require.Zero(t, fake.manageOwner, "ошибочный аргумент не передаётся в сценарий")
		})
	}
	fake := &commands{retryStatus: domain.StatusCreated}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	call(t, h, "/ReTry@keepquick_bot 42")
	require.EqualValues(t, 17, fake.manageOwner)
	require.EqualValues(t, 42, fake.manageID)
	call(t, h, "DELETE 43")
	require.EqualValues(t, 43, fake.manageID)
	help := call(t, h, "help")
	require.Contains(t, help, "retry <id>")
	require.Contains(t, help, "delete <id>")
}

func TestRetryReplies(t *testing.T) {
	fake := &commands{retryStatus: domain.StatusCreated}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	require.Equal(t, "Повтор обработки встречи #42 запущен\nСтатус: created", call(t, h, "retry 42"))

	fake.retryErr = domain.ErrInvalidTransition
	fake.retryStatus = domain.StatusCompleted
	require.Equal(t, "Встреча уже обработана", call(t, h, "retry 42"))
	for _, status := range []domain.JobStatus{
		domain.StatusCreated, domain.StatusProcessing, domain.StatusTranscribed, domain.StatusSummarized,
	} {
		fake.retryStatus = status
		require.Equal(t, "Встреча уже обрабатывается", call(t, h, "retry 42"))
	}

	fake.retryErr = domain.ErrNotFound
	require.Equal(t, "Встреча #42 не найдена", call(t, h, "retry 42"))
	fake.retryErr = errors.New("secret sql detail")
	reply := call(t, h, "retry 42")
	require.Contains(t, reply, "Не удалось выполнить команду")
	require.NotContains(t, reply, "secret sql detail")
}

func TestDeleteReplies(t *testing.T) {
	fake := &commands{}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	require.Equal(t, "Встреча #42 удалена. Очистка аудиофайла выполняется в фоне", call(t, h, "delete 42"))

	fake.deleteErr = usecase.ErrCommitUncertain
	require.Equal(t, "Не удалось подтвердить удаление встречи #42. Проверьте её наличие командой list",
		call(t, h, "delete 42"))

	fake.deleteErr = domain.ErrNotFound
	require.Equal(t, "Встреча #42 не найдена", call(t, h, "delete 42"))
	fake.deleteErr = errors.New("secret sql detail")
	reply := call(t, h, "delete 42")
	require.Contains(t, reply, "Не удалось выполнить команду")
	require.NotContains(t, reply, "secret sql detail")
}

func TestFindChatReplies(t *testing.T) {
	fake := &commands{}
	h := command.New(fake, fake, fake, fake, fake, fake, command.Options{})
	require.Equal(t, "Ничего не найдено", call(t, h, "find релиз"))
	fake.hits = []usecase.SearchHit{{
		ID: 42, CreatedAt: time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC), Status: domain.StatusCompleted,
		Snippet: "К " + usecase.MarkStart + "релизу" + usecase.MarkStop + " готовим отчёт",
	}}
	find := call(t, h, "find релиз")
	require.Contains(t, find, "#42")
	require.Contains(t, find, "Готово")
	require.Contains(t, find, "«релизу»")
	require.NotContains(t, find, usecase.MarkStart)

	require.Equal(t, "В сохранённых встречах ответа не найдено", call(t, h, "chat вопрос"))
	fake.chatAnswer = usecase.ChatAnswer{Answer: "Ответ по материалам", Sources: []int64{42, 43}}
	chat := call(t, h, "chat вопрос")
	require.Contains(t, chat, "Ответ по материалам")
	require.Contains(t, chat, "Источники: #42, #43")
	fake.chatErr = domain.ErrNotFound
	require.Equal(t, "Встреча #42 не найдена", call(t, h, "chat #42 вопрос"))
	fake.chatErr = usecase.ErrUnavailable
	require.Contains(t, call(t, h, "chat вопрос"), "Не удалось выполнить команду")
	fake.searchErr = errors.New("storage down")
	require.Contains(t, call(t, h, "find релиз"), "Не удалось выполнить команду")
}

type commandEvent struct {
	owner   int64
	eventID string
}

type commandRegistry struct {
	replies     map[commandEvent]usecase.CommandReply
	pending     map[commandEvent]bool
	lease       time.Duration
	failure     error
	completeErr error
}

func (r *commandRegistry) ClaimCommand(
	_ context.Context,
	owner int64,
	eventID string,
	lease time.Duration,
) (usecase.CommandClaim, error) {
	r.lease = lease
	if r.failure != nil {
		return usecase.CommandClaim{}, r.failure
	}
	key := commandEvent{owner: owner, eventID: eventID}
	if reply, ok := r.replies[key]; ok {
		return usecase.CommandClaim{Reply: &reply}, nil
	}
	if r.pending[key] {
		return usecase.CommandClaim{}, nil
	}
	if r.pending == nil {
		r.pending = map[commandEvent]bool{}
	}
	r.pending[key] = true
	return usecase.CommandClaim{Admitted: true}, nil
}

func (r *commandRegistry) CompleteCommand(
	_ context.Context,
	owner int64,
	eventID string,
	_ time.Time,
	reply usecase.CommandReply,
) error {
	if r.completeErr != nil {
		return r.completeErr
	}
	if r.replies == nil {
		r.replies = map[commandEvent]usecase.CommandReply{}
	}
	key := commandEvent{owner: owner, eventID: eventID}
	r.replies[key] = reply
	delete(r.pending, key)
	return nil
}

func TestVKCommandReservation(t *testing.T) {
	registry := &commandRegistry{failure: errors.New("database unavailable")}
	fake := &commands{}
	h := command.New(
		fake,
		fake,
		fake,
		fake,
		fake,
		fake,
		command.Options{Delivery: usecase.NewCommandDelivery(registry, usecase.WithCommandLease(time.Minute))},
	)
	require.Contains(t, call(t, h, "chat question"), "Не удалось выполнить команду")
	require.Empty(t, fake.chatQuestion)
	require.Equal(t, time.Minute, registry.lease)
	fake.chatAnswer = usecase.ChatAnswer{Answer: "Ответ по материалам"}
	registry.failure = nil
	first := call(t, h, "chat question")
	require.Contains(t, first, "Ответ по материалам")
	require.Equal(t, "question", fake.chatQuestion)
	fake.chatQuestion = ""
	require.Equal(t, first, call(t, h, "chat question"))
	require.Empty(t, fake.chatQuestion, "redelivery must not execute the command again")
	call(t, h, "load sample.ogg")
	require.Equal(t, "sample.ogg", fake.sample)
}

func TestVKCommandHeldReservationRetriesLater(t *testing.T) {
	registry := &commandRegistry{
		pending: map[commandEvent]bool{{owner: 17, eventID: "21"}: true},
	}
	fake := &commands{}
	h := command.New(
		fake,
		fake,
		fake,
		fake,
		fake,
		fake,
		command.Options{Delivery: usecase.NewCommandDelivery(registry)},
	)
	reply := h.Handle(t.Context(), command.Request{
		Platform: domain.PlatformVK, ExternalID: "12", Text: "help", SourceEventID: "21",
	})
	require.True(t, reply.RetryLater, "held reservation must ask the platform to retry")
	require.Empty(t, reply.Parts)
	require.Nil(t, reply.File)
}

func TestVKCommandSaveFailureRetriesLater(t *testing.T) {
	for _, logger := range []*slog.Logger{nil, slog.New(slog.DiscardHandler)} {
		registry := &commandRegistry{completeErr: errors.New("database unavailable")}
		fake := &commands{}
		h := command.New(
			fake,
			fake,
			fake,
			fake,
			fake,
			fake,
			command.Options{Delivery: usecase.NewCommandDelivery(registry), Logger: logger},
		)
		reply := h.Handle(t.Context(), command.Request{
			Platform: domain.PlatformVK, ExternalID: "12", Text: "help", SourceEventID: "21",
		})
		require.True(t, reply.RetryLater, "save failure must ask the platform to retry")
		require.Empty(t, reply.Parts)
		require.Nil(t, reply.File)
	}
}
