// Package command разбирает команды и формирует общие ответы для ботов.
package command

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

const commandSaveTimeout = 5 * time.Second

// DeliveryLease задаёт срок резервирования команды, покрывающий полный бюджет её выполнения
// и сохранение ответа.
func DeliveryLease(commandTimeout time.Duration) time.Duration {
	return commandTimeout + commandSaveTimeout
}

// Attachment описывает полученное от платформы вложение. Поток открывается при первом чтении.
type Attachment struct {
	Name, Format, MIME string
	Size               int64
	Open               func(context.Context) (io.ReadCloser, error)
	Voice              bool
}

// Request содержит идентичность отправителя и событие платформы.
type Request struct {
	Platform                        domain.Platform
	ExternalID, Text, SourceEventID string
	Attachment                      *Attachment
	TextLimit                       int
}

// Response содержит текстовые части в порядке отправки или файл.
type Response struct {
	Parts []string
	File  *File
	// RetryLater просит транспорт ответить ошибкой, чтобы платформа повторила доставку позже.
	RetryLater bool
}

// File содержит имя и полное содержимое текстового документа.
type File struct {
	Name, Text string
}

// Users определяет владельца текущего запроса.
type Users interface {
	RegisterUser(context.Context, domain.Platform, string) (domain.User, error)
}

// Uploads принимает записи и тестовые образцы.
type Uploads interface {
	UploadMeeting(context.Context, int64, usecase.UploadInput) (usecase.UploadResult, error)
	UploadSample(context.Context, int64, string, string) (usecase.UploadResult, error)
}

// Queries читает встречи владельца.
type Queries interface {
	ListMeetings(context.Context, int64, int64) (usecase.MeetingPage, error)
	GetStatus(context.Context, int64, int64) (usecase.StatusView, error)
	GetMeeting(context.Context, int64, int64) (usecase.MeetingContent, error)
}

// Searcher ищет встречи владельца по тексту.
type Searcher interface {
	SearchMeetings(context.Context, int64, string) ([]usecase.SearchHit, error)
}

// Chat отвечает на вопрос по материалам владельца.
type Chat interface {
	AskQuestion(ctx context.Context, owner, meetingID int64, question string) (usecase.ChatAnswer, error)
}

// Manager управляет встречей владельца: ручной повтор и удаление.
type Manager interface {
	RetryMeeting(ctx context.Context, owner, id int64) (domain.JobStatus, error)
	DeleteMeeting(ctx context.Context, owner, id int64) error
}

// Options задаёт лимиты и диагностику обработчика.
type Options struct {
	Delivery *usecase.CommandDelivery
	Formats  []string
	MaxBytes int64
	Logger   *slog.Logger
}

// Handler вызывает сценарии от имени владельца.
type Handler struct {
	users   Users
	uploads Uploads
	queries Queries
	search  Searcher
	chats   Chat
	manager Manager
	opts    Options
}

// New собирает общий обработчик команд.
func New(
	users Users,
	uploads Uploads,
	queries Queries,
	search Searcher,
	chats Chat,
	manager Manager,
	opts Options,
) *Handler {
	return &Handler{
		users: users, uploads: uploads, queries: queries,
		search: search, chats: chats, manager: manager, opts: opts,
	}
}

// Handle возвращает один ответ на событие платформы.
func (h *Handler) Handle(ctx context.Context, req Request) Response {
	user, err := h.users.RegisterUser(ctx, req.Platform, req.ExternalID)
	if err != nil {
		return h.failure(req, "registration")
	}
	ctx = usecase.WithLogAttrs(ctx, slog.Int64("user_id", user.ID))
	if req.Attachment != nil && req.Attachment.Voice {
		return h.load(ctx, req, user.ID, "")
	}
	name, arg := parse(req.Text)
	if name == "load" || (name == "" && req.Attachment != nil) {
		return h.load(ctx, req, user.ID, arg)
	}
	if req.Platform == domain.PlatformVK && h.opts.Delivery != nil {
		return h.vkCommand(ctx, req, user.ID, name, arg)
	}
	return h.dispatch(ctx, req, user.ID, name, arg)
}

func (h *Handler) vkCommand(ctx context.Context, req Request, owner int64, name, arg string) Response {
	claim, claimErr := h.opts.Delivery.Begin(ctx, owner, req.SourceEventID)
	if claimErr != nil {
		return h.failure(req, "command reservation")
	}
	if h.opts.Logger != nil {
		h.opts.Logger.DebugContext(
			ctx,
			"command delivery",
			"event_id",
			req.SourceEventID,
			"admitted",
			claim.Admitted,
			"replayed",
			claim.Reply != nil,
		)
	}
	if claim.Reply != nil {
		return storedResponse(*claim.Reply)
	}
	if !claim.Admitted {
		if h.opts.Logger != nil {
			h.opts.Logger.DebugContext(ctx, "command delivery held", "event_id", req.SourceEventID)
		}
		return Response{RetryLater: true}
	}
	response := h.dispatch(ctx, req, owner, name, arg)
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandSaveTimeout)
	defer cancel()
	if err := h.opts.Delivery.Complete(
		saveCtx,
		owner,
		req.SourceEventID,
		claim.ClaimedAt,
		storedReply(response),
	); err != nil {
		if h.opts.Logger != nil {
			h.opts.Logger.WarnContext(
				ctx,
				"command result save failed",
				"event_id",
				req.SourceEventID,
				"error",
				err,
			)
		}
		// Без сохранённого ответа повторная доставка не сможет переотправить результат.
		return Response{RetryLater: true}
	}
	return response
}

func storedReply(response Response) usecase.CommandReply {
	reply := usecase.CommandReply{Parts: response.Parts}
	if response.File != nil {
		reply.File = &usecase.CommandFile{Name: response.File.Name, Text: response.File.Text}
	}
	return reply
}

func storedResponse(reply usecase.CommandReply) Response {
	response := Response{Parts: reply.Parts}
	if reply.File != nil {
		response.File = &File{Name: reply.File.Name, Text: reply.File.Text}
	}
	return response
}

func (h *Handler) dispatch(ctx context.Context, req Request, owner int64, name, arg string) Response {
	switch name {
	case "start":
		return plain(welcome)
	case "list":
		return h.list(ctx, req, owner, arg)
	case "status":
		return h.status(ctx, req, owner, arg)
	case "get":
		return h.get(ctx, req, owner, arg)
	case "find":
		return h.find(ctx, req, owner, arg)
	case "chat":
		return h.chat(ctx, req, owner, arg)
	case "retry":
		return h.retry(ctx, req, owner, arg)
	case "delete":
		return h.delete(ctx, req, owner, arg)
	case "help", "":
		return plain(help)
	default:
		return plain(unknownCommand)
	}
}

func (h *Handler) failure(req Request, operation string) Response {
	if h.opts.Logger != nil {
		h.opts.Logger.Warn(
			"bot command failed",
			"platform",
			req.Platform,
			"event_id",
			req.SourceEventID,
			"operation",
			operation,
		)
	}
	return plain(unavailable)
}

func (h *Handler) load(ctx context.Context, req Request, owner int64, path string) Response {
	if req.Attachment == nil {
		if path == "" {
			return usage("load <path>")
		}
		sample, _ := strings.CutPrefix(path, "testdata/")
		result, err := h.uploads.UploadSample(ctx, owner, sample, req.SourceEventID)
		return h.admission(req, result, err)
	}
	a := req.Attachment
	stream := &attachmentReader{open: func() (io.ReadCloser, error) { return a.Open(ctx) }}
	defer stream.close()
	result, err := h.uploads.UploadMeeting(ctx, owner, usecase.UploadInput{
		SourceName: a.Name, Format: a.Format, MIME: a.MIME, DeclaredSize: a.Size,
		SourceEventID: req.SourceEventID, Content: stream,
	})
	return h.admission(req, result, err)
}

type attachmentReader struct {
	open   func() (io.ReadCloser, error)
	stream io.ReadCloser
}

// Read лениво открывает вложение при первом чтении.
func (r *attachmentReader) Read(p []byte) (int, error) {
	if r.stream == nil {
		stream, err := r.open()
		if err != nil {
			return 0, fmt.Errorf("open attachment: %w", err)
		}
		r.stream = stream
	}
	return r.stream.Read(p) //nolint:wrapcheck // io.Reader сохраняет исходный io.EOF.
}

func (r *attachmentReader) close() {
	if r.stream != nil {
		_ = r.stream.Close()
	}
}
