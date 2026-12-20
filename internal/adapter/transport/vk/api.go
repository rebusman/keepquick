package vk

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport"
)

const randomIDHeadroom = 1 << 30

// apiError — ошибка VK API с кодом; по коду транспорт отличает постоянные отказы доставки.
type apiError struct{ code int }

func (e apiError) Error() string { return fmt.Sprintf("VK API error %d", e.code) }

// Send доставляет готовый ответ внешнему идентификатору пользователя без повторов поверх обычной
// отправки.
func (b *Bot) Send(ctx context.Context, externalID string, response command.Response) error {
	return b.send(ctx, externalID, response)
}

func (b *Bot) send(ctx context.Context, recipient string, response command.Response) error {
	base, err := newRandomID()
	if err != nil {
		return err
	}
	next := base
	return b.deliver(ctx, recipient, response, func(_ int, _ string) uint32 {
		id := next
		next++
		return id
	})
}

func (b *Bot) sendReply(ctx context.Context, recipient, eventID string, response command.Response) error {
	if eventID == "" {
		return b.send(ctx, recipient, response)
	}
	return b.deliver(ctx, recipient, response, func(index int, content string) uint32 {
		return replyRandomID(recipient, eventID, strconv.Itoa(index)+"\x00"+content)
	})
}

func (b *Bot) deliver(
	ctx context.Context,
	recipient string,
	response command.Response,
	randomID func(index int, content string) uint32,
) error {
	var oversized error
	for index, part := range response.Parts {
		err := b.sendMessage(ctx, recipient, randomID(index, "message\x00"+part), "message", part)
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
	ref, err := b.uploadDocument(ctx, recipient, response.File)
	if err != nil {
		return err
	}
	content := "file\x00" + response.File.Name + "\x00" + response.File.Text
	if err = b.sendMessage(ctx, recipient, randomID(len(response.Parts), content), "attachment", ref); err != nil {
		return err
	}
	return oversized
}

func newRandomID() (uint32, error) {
	var bits [4]byte
	if _, err := rand.Read(bits[:]); err != nil {
		return 0, fmt.Errorf("VK message ID: %w", err)
	}
	return boundedRandomID(binary.BigEndian.Uint32(bits[:])), nil
}

func replyRandomID(recipient, eventID, content string) uint32 {
	sum := sha256.Sum256([]byte(recipient + "\x00" + eventID + "\x00" + content))
	return boundedRandomID(binary.BigEndian.Uint32(sum[:4]))
}

func boundedRandomID(value uint32) uint32 {
	return max(value%randomIDHeadroom, 1)
}

func (b *Bot) sendMessage(ctx context.Context, recipient string, randomID uint32, field, value string) error {
	return b.call(ctx, "messages.send", url.Values{
		"peer_id": {recipient}, "random_id": {strconv.FormatUint(uint64(randomID), 10)}, field: {value},
	}, nil)
}

func (b *Bot) uploadDocument(ctx context.Context, recipient string, file *command.File) (string, error) {
	var server struct {
		URL string `json:"upload_url"`
	}
	if err := b.call(
		ctx,
		"docs.getMessagesUploadServer",
		url.Values{"peer_id": {recipient}, "type": {"doc"}},
		&server,
	); err != nil {
		return "", err
	}
	token, err := b.upload(ctx, server.URL, file)
	if err != nil {
		return "", err
	}
	var saved struct {
		Doc struct {
			OwnerID   int64  `json:"owner_id"`
			ID        int64  `json:"id"`
			AccessKey string `json:"access_key"`
		} `json:"doc"`
	}
	if saveErr := b.call(ctx, "docs.save", url.Values{"file": {token}, "title": {file.Name}}, &saved); saveErr != nil {
		return "", saveErr
	}
	if saved.Doc.ID <= 0 || saved.Doc.OwnerID == 0 {
		return "", transport.ErrProtocol
	}
	ref := fmt.Sprintf("doc%d_%d", saved.Doc.OwnerID, saved.Doc.ID)
	if saved.Doc.AccessKey != "" {
		ref += "_" + saved.Doc.AccessKey
	}
	return ref, nil
}

func (b *Bot) upload(ctx context.Context, endpoint string, file *command.File) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil ||
		(u.Scheme != "https" && (u.Scheme != "http" || !strings.HasPrefix(b.opts.BaseURL, "http://"))) {
		return "", transport.ErrProtocol
	}
	data, mediaType, err := transport.Multipart(file, "file", nil)
	if err != nil {
		return "", fmt.Errorf("VK document body: %w", err)
	}
	req, err := transport.Request(ctx, http.MethodPost, endpoint, data)
	if err != nil {
		return "", fmt.Errorf("VK document request: %w", err)
	}
	req.Header.Set("Content-Type", mediaType)
	var uploaded struct {
		File string `json:"file"`
	}
	if decodeErr := transport.Decode(b.opts.Client, req, &uploaded, b.opts.MaxResponseBytes); decodeErr != nil {
		return "", fmt.Errorf("VK document upload: %w", decodeErr)
	}
	if uploaded.File == "" {
		return "", transport.ErrProtocol
	}
	return uploaded.File, nil
}

func (b *Bot) call(ctx context.Context, method string, values url.Values, result any) error {
	values.Set("access_token", b.opts.Token)
	values.Set("v", apiVersion)
	req, err := transport.Request(ctx, http.MethodPost, b.opts.BaseURL+"/"+method, strings.NewReader(values.Encode()))
	if err != nil {
		return fmt.Errorf("VK %s request: %w", method, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	var reply struct {
		Response json.RawMessage `json:"response"`
		Error    *struct {
			Code int `json:"error_code"`
		} `json:"error"`
	}
	if decodeErr := transport.Decode(b.opts.Client, req, &reply, b.opts.MaxResponseBytes); decodeErr != nil {
		return fmt.Errorf("VK %s response: %w", method, decodeErr)
	}
	if reply.Error != nil {
		return fmt.Errorf("VK %s: %w", method, apiError{code: reply.Error.Code})
	}
	if len(reply.Response) == 0 || (result != nil && json.Unmarshal(reply.Response, result) != nil) {
		return transport.ErrProtocol
	}
	return nil
}
