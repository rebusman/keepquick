// Package telegram принимает обновления и отправляет ответы через Telegram Bot API.
package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport"
	"keepquick/internal/domain"
)

const (
	apiURL    = "https://api.telegram.org"
	textLimit = 4000

	maxDeliveryAttempts = 5
	deliveryDeadline    = 2 * time.Minute
)

// Options содержит настройки Telegram-транспорта.
type Options struct {
	MaxResponseBytes  int64
	Token, BaseURL    string
	Client, Downloads *http.Client
	CommandTimeout    time.Duration
	SendTimeout       time.Duration
	Logger            *slog.Logger
}

// Bot сопоставляет обновления Telegram и общие команды.
type Bot struct {
	handler transport.Handler
	opts    Options
}

// New собирает Telegram-транспорт. BaseURL можно задать для локальной подмены API.
func New(handler transport.Handler, opts Options) *Bot {
	if opts.BaseURL == "" {
		opts.BaseURL = apiURL
	}
	if opts.SendTimeout <= 0 {
		opts.SendTimeout = opts.CommandTimeout
	}
	return &Bot{handler: handler, opts: opts}
}

// Update — входящее обновление Telegram.
type Update struct {
	ID      int64    `json:"update_id"`
	Message *Message `json:"message"`
}

// Message содержит используемые поля текстового сообщения или вложения.
type Message struct {
	From struct {
		ID int64 `json:"id"`
	} `json:"from"`
	Chat struct {
		Type string `json:"type"`
	} `json:"chat"`
	Text     string      `json:"text"`
	Caption  string      `json:"caption"`
	Voice    *Attachment `json:"voice"`
	Audio    *Attachment `json:"audio"`
	Document *Attachment `json:"document"`
}

// Attachment описывает полученный от Telegram файл.
type Attachment struct {
	ID   string `json:"file_id"`
	Name string `json:"file_name"`
	MIME string `json:"mime_type"`
	Size int64  `json:"file_size"`
}

// HandleUpdate передаёт распознанное событие командам и отправляет результат отправителю.
func (b *Bot) HandleUpdate(ctx context.Context, update Update) error {
	return b.handleUpdate(ctx, update, false)
}

func (b *Bot) handleUpdate(ctx context.Context, update Update, retry bool) error {
	msg := update.Message
	if msg == nil || msg.From.ID <= 0 {
		return nil
	}
	if msg.Chat.Type != "private" {
		if b.opts.Logger != nil {
			b.opts.Logger.DebugContext(ctx, "Telegram event skipped outside private chat", "event_id", update.ID)
		}
		return nil
	}
	commandCtx, cancel := context.WithTimeout(ctx, b.opts.CommandTimeout)
	defer cancel()

	sender := strconv.FormatInt(msg.From.ID, 10)
	req := command.Request{
		Platform: domain.PlatformTelegram, ExternalID: sender, Text: msg.Text, TextLimit: textLimit,
		SourceEventID: strconv.FormatInt(update.ID, 10), Attachment: b.attachment(msg),
	}
	if req.Text == "" {
		req.Text = msg.Caption
	}
	if b.opts.Logger != nil && req.Attachment != nil {
		b.opts.Logger.DebugContext(ctx, "Telegram attachment classified",
			"event_id", update.ID, "size", req.Attachment.Size, "has_format", req.Attachment.Format != "")
	}
	response := b.handler.Handle(commandCtx, req)
	return b.send(ctx, sender, response, retry)
}

func (b *Bot) attachment(msg *Message) *command.Attachment {
	a := msg.Voice
	if a == nil {
		a = msg.Audio
	}
	if a == nil {
		a = msg.Document
	}
	if a == nil {
		return nil
	}
	mediaType := a.MIME
	if mediaType == "" && msg.Voice != nil {
		mediaType = "audio/ogg"
	}
	return &command.Attachment{
		Name: a.Name, Format: transport.Format(a.Name, mediaType), MIME: mediaType, Size: a.Size,
		Voice: msg.Voice != nil,
		Open:  func(ctx context.Context) (io.ReadCloser, error) { return b.download(ctx, a.ID) },
	}
}

func (b *Bot) download(ctx context.Context, id string) (io.ReadCloser, error) {
	var file struct {
		Path string `json:"file_path"`
	}
	if err := b.form(ctx, "getFile", url.Values{"file_id": {id}}, &file); err != nil {
		return nil, err
	}
	if file.Path == "" {
		return nil, transport.ErrProtocol
	}
	endpoint := b.opts.BaseURL + "/file/bot" + b.opts.Token + "/" + (&url.URL{Path: file.Path}).EscapedPath()
	stream, err := transport.Download(ctx, b.opts.Downloads, endpoint, strings.HasPrefix(b.opts.BaseURL, "http://"))
	if err != nil {
		return nil, fmt.Errorf("telegram download: %w", err)
	}
	return stream, nil
}

// Send доставляет готовый ответ внешнему идентификатору пользователя без повторов поверх обычной
// отправки.
func (b *Bot) Send(ctx context.Context, externalID string, response command.Response) error {
	return b.send(ctx, externalID, response, false)
}

func (b *Bot) send(ctx context.Context, recipient string, response command.Response, retry bool) error {
	if retry {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, deliveryDeadline)
		defer cancel()
	}
	remaining := maxDeliveryAttempts
	if b.opts.Logger != nil {
		b.opts.Logger.DebugContext(
			ctx,
			"sending Telegram response",
			"parts",
			len(response.Parts),
			"retry",
			retry,
		)
	}
	var oversized error
	for _, part := range response.Parts {
		err := b.deliver(ctx, retry, &remaining, func(attempt context.Context) error {
			return b.form(attempt, "sendMessage", url.Values{"chat_id": {recipient}, "text": {part}}, nil)
		})
		if errors.Is(err, transport.ErrResponseTooLarge) {
			oversized = err
			continue
		}
		if err != nil {
			return err
		}
	}
	if response.File == nil {
		return oversized
	}
	data, mediaType, err := transport.Multipart(response.File, "document", map[string]string{"chat_id": recipient})
	if err != nil {
		return fmt.Errorf("telegram document: %w", err)
	}
	err = b.deliver(ctx, retry, &remaining, func(attempt context.Context) error {
		return b.call(attempt, "sendDocument", mediaType, bytes.NewReader(data.Bytes()), nil)
	})
	if err == nil {
		return oversized
	}
	return err
}

func (b *Bot) deliver(ctx context.Context, retry bool, remaining *int, send func(context.Context) error) error {
	var lastErr error
	backoff := time.Second
	for ctx.Err() == nil {
		if retry {
			if *remaining <= 0 {
				return errors.New("telegram delivery: response attempt limit reached")
			}
			*remaining--
		}
		attempt, cancel := context.WithTimeout(ctx, b.opts.SendTimeout)
		err := send(attempt)
		cancel()
		if err != nil && retry && errors.Is(err, transport.ErrResponseTooLarge) && b.opts.Logger != nil {
			b.opts.Logger.WarnContext(ctx, "confirmation exceeds response limit, not retrying",
				"max_response_bytes", b.opts.MaxResponseBytes)
		}
		if err == nil || !retry || permanentDeliveryError(err) {
			return err
		}
		lastErr = err
		if *remaining == 0 {
			return fmt.Errorf("telegram delivery: gave up after %d attempts: %w", maxDeliveryAttempts, err)
		}
		// Задержка удваивается после каждой неудачи; Retry-After от Telegram — нижняя граница.
		waitToRetry(ctx, max(retryDelay(err), backoff))
		backoff *= 2
	}
	return fmt.Errorf("telegram delivery: %w", errors.Join(ctx.Err(), lastErr))
}

func permanentDeliveryError(err error) bool {
	if errors.Is(err, transport.ErrResponseTooLarge) {
		return true
	}
	status, ok := errors.AsType[transport.StatusError](err)
	return ok && status < http.StatusInternalServerError &&
		status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
}

type rateLimitError struct {
	cause error
	delay time.Duration
}

// Error возвращает текст исходной ошибки.
func (e *rateLimitError) Error() string { return e.cause.Error() }

// Unwrap возвращает исходную ошибку для errors.Is и errors.As.
func (e *rateLimitError) Unwrap() error { return e.cause }

func retryDelay(err error) time.Duration {
	if limited, ok := errors.AsType[*rateLimitError](err); ok {
		return limited.delay
	}
	return time.Second
}

func waitToRetry(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (b *Bot) form(ctx context.Context, method string, values url.Values, result any) error {
	return b.call(ctx, method, "application/x-www-form-urlencoded", strings.NewReader(values.Encode()), result)
}

func (b *Bot) call(ctx context.Context, method, mediaType string, data io.Reader, result any) error {
	endpoint := b.opts.BaseURL + "/bot" + b.opts.Token + "/" + method
	req, err := transport.Request(ctx, http.MethodPost, endpoint, data)
	if err != nil {
		return fmt.Errorf("telegram %s request: %w", method, err)
	}
	req.Header.Set("Content-Type", mediaType)
	var reply struct {
		OK         bool            `json:"ok"`
		Code       int             `json:"error_code"`
		Result     json.RawMessage `json:"result"`
		Parameters struct {
			RetryAfter int64 `json:"retry_after"`
		} `json:"parameters"`
	}
	responseErr := transport.Decode(b.opts.Client, req, &reply, b.opts.MaxResponseBytes)
	if responseErr == nil && !reply.OK && reply.Code > 0 {
		responseErr = transport.StatusError(reply.Code)
	}
	if responseErr != nil {
		return fmt.Errorf("telegram %s response: %w", method, withRetryDelay(responseErr, reply.Parameters.RetryAfter))
	}
	if !reply.OK {
		return fmt.Errorf("telegram %s: %w", method, transport.ErrProtocol)
	}
	if result != nil && json.Unmarshal(reply.Result, result) != nil {
		return transport.ErrProtocol
	}
	return nil
}

func withRetryDelay(err error, retryAfter int64) error {
	if errors.Is(err, transport.StatusError(http.StatusTooManyRequests)) && retryAfter > 0 {
		seconds := min(retryAfter, math.MaxInt64/int64(time.Second))
		return &rateLimitError{cause: err, delay: time.Duration(seconds) * time.Second}
	}
	return err
}
