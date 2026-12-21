// Package vk принимает события VK Callback API и отправляет ответы через VK API.
package vk

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport"
	"keepquick/internal/domain"
)

const (
	apiURL           = "https://api.vk.com/method"
	apiVersion       = "5.199"
	textLimit        = 4000
	maxCallbackBytes = 1 << 20
	formatMP3        = "mp3"
)

// Options содержит настройки VK-транспорта.
type Options struct {
	MaxResponseBytes                     int64
	Token, Secret, Confirmation, BaseURL string
	Client, Downloads                    *http.Client
	CommandTimeout, SendTimeout          time.Duration
	Logger                               *slog.Logger
}

// Bot обслуживает Callback API и возвращает ответы отправителю.
type Bot struct {
	handler transport.Handler
	opts    Options
}

// New собирает VK-транспорт. BaseURL можно задать для локальной подмены API.
func New(handler transport.Handler, opts Options) *Bot {
	if opts.BaseURL == "" {
		opts.BaseURL = apiURL
	}
	if opts.SendTimeout <= 0 {
		opts.SendTimeout = opts.CommandTimeout
	}
	return &Bot{handler: handler, opts: opts}
}

type event struct {
	Type   string `json:"type"`
	ID     string `json:"event_id"`
	Secret string `json:"secret"`
	Object struct {
		Message message `json:"message"`
	} `json:"object"`
}

type message struct {
	FromID      int64        `json:"from_id"`
	PeerID      int64        `json:"peer_id"`
	Text        string       `json:"text"`
	Attachments []attachment `json:"attachments"`
}

type attachment struct {
	Type  string `json:"type"`
	Voice struct {
		OGG string `json:"link_ogg"`
		MP3 string `json:"link_mp3"`
	} `json:"audio_message"`
	Doc struct {
		Title     string `json:"title"`
		Extension string `json:"ext"`
		Size      int64  `json:"size"`
		URL       string `json:"url"`
	} `json:"doc"`
	Audio struct {
		Title string `json:"title"`
		URL   string `json:"url"`
	} `json:"audio"`
}

// ServeHTTP проверяет секрет Callback API перед подтверждением или обработкой события.
func (b *Bot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	e, valid := readEvent(r.Body)
	if !valid {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if b.opts.Secret == "" || subtle.ConstantTimeCompare([]byte(e.Secret), []byte(b.opts.Secret)) != 1 {
		w.WriteHeader(http.StatusForbidden)
		return
	}

	switch e.Type {
	case "confirmation":
		_, _ = io.WriteString(w, b.opts.Confirmation)
		return
	case "message_new":
		if status := b.handleMessage(r.Context(), e); status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
	}
	_, _ = io.WriteString(w, "ok")
}

func readEvent(body io.Reader) (event, bool) {
	raw, err := io.ReadAll(io.LimitReader(body, maxCallbackBytes+1))
	if err != nil || len(raw) > maxCallbackBytes {
		return event{}, false
	}
	var e event
	if json.Unmarshal(raw, &e) != nil {
		return event{}, false
	}
	return e, true
}

// pendingEventError помечает событие, резервирование которого ещё не завершено:
// транспорту следует ответить ошибкой, чтобы платформа повторила доставку позже.
type pendingEventError struct{}

func (pendingEventError) Error() string { return "event reservation is not finished" }

func (b *Bot) handleMessage(ctx context.Context, e event) int {
	msg := e.Object.Message
	if msg.FromID <= 0 {
		return http.StatusBadRequest
	}
	if msg.PeerID != msg.FromID {
		if b.opts.Logger != nil {
			b.opts.Logger.DebugContext(ctx, "VK event skipped outside private chat", "event_id", e.ID)
		}
		return http.StatusOK
	}
	err := b.handle(ctx, e)
	if _, pending := errors.AsType[pendingEventError](err); pending {
		return http.StatusServiceUnavailable
	}
	if err != nil {
		if b.opts.Logger != nil {
			b.opts.Logger.WarnContext(
				ctx,
				"VK reply delivery failed",
				"event_id",
				e.ID,
				"error_code",
				"transport_failed",
			)
		}
		// Временный сбой не подтверждаем: VK повторит событие, и сохранённый ответ уйдёт заново.
		if !permanentDeliveryError(err) {
			return http.StatusServiceUnavailable
		}
	}
	return http.StatusOK
}

// Постоянные коды ошибок VK API: повторная доставка их не исправит.
const (
	vkErrAuth        = 5   // неверный access_token
	vkErrPermission  = 7   // действие запрещено
	vkErrGroupAuth   = 27  // ошибка авторизации группы
	vkErrAppAuth     = 28  // ошибка авторизации приложения
	vkErrParam       = 100 // неверный параметр запроса
	vkErrBlockedUser = 901 // пользователь не принимает сообщения
	vkErrUserPrivacy = 902 // настройки приватности запрещают отправку
)

// permanentDeliveryError отличает отказы доставки, которые повторная доставка не исправит:
// постоянные коды VK API и HTTP-статусы клиента, кроме таймаута и лимита запросов.
func permanentDeliveryError(err error) bool {
	if errors.Is(err, transport.ErrResponseTooLarge) {
		return true
	}
	if status, ok := errors.AsType[transport.StatusError](err); ok {
		// 3xx — временный сбой: клиент не следует редиректам, а повторная доставка переотправит ответ.
		return status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
			status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
	}
	api, ok := errors.AsType[apiError](err)
	if !ok {
		return false
	}
	switch api.code {
	case vkErrAuth, vkErrPermission, vkErrGroupAuth, vkErrAppAuth, vkErrParam, vkErrBlockedUser, vkErrUserPrivacy:
		return true
	}
	return false
}

func (b *Bot) handle(ctx context.Context, e event) error {
	commandCtx, cancel := context.WithTimeout(ctx, b.opts.CommandTimeout)
	defer cancel()

	msg := e.Object.Message
	from := strconv.FormatInt(msg.FromID, 10)
	file := b.firstAttachment(msg.Attachments)
	if file != nil && file.Voice && b.opts.Logger != nil {
		b.opts.Logger.DebugContext(ctx, "VK voice attachment selected", "event_id", e.ID)
	}
	response := b.handler.Handle(commandCtx, command.Request{
		Platform: domain.PlatformVK, ExternalID: from, Text: msg.Text, TextLimit: textLimit,
		SourceEventID: e.ID, Attachment: file,
	})
	if response.RetryLater {
		return pendingEventError{}
	}
	if len(response.Parts) == 0 && response.File == nil {
		return nil
	}
	sendCtx, sendCancel := context.WithTimeout(ctx, b.opts.SendTimeout)
	defer sendCancel()
	return b.sendReply(sendCtx, from, e.ID, response)
}

func (b *Bot) firstAttachment(attachments []attachment) *command.Attachment {
	for _, a := range attachments {
		if a.Type == "audio_message" {
			return b.voice(a)
		}
	}
	for _, a := range attachments {
		switch a.Type {
		case "doc":
			format := strings.ToLower(strings.TrimPrefix(a.Doc.Extension, "."))
			if format == "" {
				format = transport.Format(a.Doc.Title, "")
			}
			return b.file(a.Doc.Title, format, mediaType(format), a.Doc.Size, a.Doc.URL)
		case "audio":
			return b.audio(a)
		}
	}
	return nil
}

func (b *Bot) voice(a attachment) *command.Attachment {
	format, endpoint := "ogg", a.Voice.OGG
	if endpoint == "" {
		format, endpoint = formatMP3, a.Voice.MP3
	}
	file := b.file("", format, mediaType(format), 0, endpoint)
	file.Voice = true
	return file
}

func (b *Bot) audio(a attachment) *command.Attachment {
	format := formatMP3
	if endpoint, err := url.Parse(a.Audio.URL); err == nil {
		if extension := strings.TrimPrefix(path.Ext(endpoint.Path), "."); extension != "" {
			format = strings.ToLower(extension)
		}
	}
	return b.file(a.Audio.Title, format, mediaType(format), 0, a.Audio.URL)
}

func (b *Bot) file(name, format, mime string, size int64, endpoint string) *command.Attachment {
	return &command.Attachment{
		Name: name, Format: format, MIME: mime, Size: size,
		Open: func(ctx context.Context) (io.ReadCloser, error) {
			stream, err := transport.Download(
				ctx,
				b.opts.Downloads,
				endpoint,
				strings.HasPrefix(b.opts.BaseURL, "http://"),
			)
			if err != nil {
				return nil, fmt.Errorf("VK download: %w", err)
			}
			return stream, nil
		},
	}
}

func mediaType(format string) string {
	switch format {
	case "ogg":
		return "audio/ogg"
	case formatMP3:
		return "audio/mpeg"
	case "wav":
		return "audio/wav"
	case "m4a":
		return "audio/mp4"
	case "txt":
		return "text/plain"
	default:
		return "application/octet-stream"
	}
}
