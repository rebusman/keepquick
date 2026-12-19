// Package transport содержит общий HTTP-код адаптеров платформ.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"path"
	"strings"

	"keepquick/internal/adapter/command"
)

// Handler — общий обработчик команд.
type Handler interface {
	Handle(context.Context, command.Request) command.Response
}

const maxDecodeBody = 4 << 20

// ErrProtocol означает неожиданный ответ платформы.
var ErrProtocol = errors.New("invalid platform response")

// ErrResponseTooLarge означает, что ответ платформы превысил лимит размера.
var ErrResponseTooLarge = fmt.Errorf("%w: response too large", ErrProtocol)

// StatusError содержит только код ответа платформы.
type StatusError int

// Error возвращает код ответа платформы.
func (s StatusError) Error() string {
	return fmt.Sprintf("platform HTTP status %d", s)
}

// Decode выполняет запрос и разбирает JSON без передачи URL и тела ответа в ошибки.
func Decode(client *http.Client, req *http.Request, result any, limit int64) error {
	response, err := open(client, req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if limit <= 0 {
		limit = maxDecodeBody
	}
	if statusErr := responseStatus(response.StatusCode); statusErr != nil {
		if response.StatusCode == http.StatusTooManyRequests {
			const maxErrorBody = 16 << 10
			_ = decodeBody(response.Body, result, min(limit, maxErrorBody))
		}
		return statusErr
	}
	return decodeBody(response.Body, result, limit)
}

func decodeBody(r io.Reader, result any, limit int64) error {
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(body)) > limit {
		return ErrResponseTooLarge
	}
	if err != nil || json.Unmarshal(body, result) != nil {
		return ErrProtocol
	}
	return nil
}

// Request создаёт запрос, исключая потенциально секретный URL из ошибки.
func Request(ctx context.Context, method, endpoint string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, ErrProtocol
	}
	return req, nil
}

func open(client *http.Client, req *http.Request) (*http.Response, error) {
	response, err := client.Do(req) //nolint:gosec // Защищённый клиент передаёт composition root.
	if err != nil {
		if cause := req.Context().Err(); cause != nil {
			return nil, fmt.Errorf("platform request: %w", cause)
		}
		return nil, errors.New("platform request failed")
	}
	return response, nil
}

func responseStatus(code int) error {
	if code < http.StatusOK || code >= http.StatusMultipleChoices {
		return StatusError(code)
	}
	return nil
}

// Download открывает поток файла. Незащищённый HTTP доступен только для локального тестового API.
func Download(ctx context.Context, client *http.Client, endpoint string, allowHTTP bool) (io.ReadCloser, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "https" && (!allowHTTP || u.Scheme != "http")) {
		return nil, ErrProtocol
	}
	req, err := Request(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	response, err := open(client, req)
	if err != nil {
		return nil, err
	}
	if statusErr := responseStatus(response.StatusCode); statusErr != nil {
		_ = response.Body.Close()
		return nil, statusErr
	}
	return response.Body, nil
}

// Multipart собирает отправку текстового документа.
func Multipart(file *command.File, field string, fields map[string]string) (*bytes.Buffer, string, error) {
	var data bytes.Buffer
	writer := multipart.NewWriter(&data)
	for key, value := range fields {
		if err := writer.WriteField(key, value); err != nil {
			return nil, "", ErrProtocol
		}
	}
	part, err := writer.CreateFormFile(field, file.Name)
	if err != nil {
		return nil, "", ErrProtocol
	}
	if _, writeErr := io.WriteString(part, file.Text); writeErr != nil {
		return nil, "", ErrProtocol
	}
	if closeErr := writer.Close(); closeErr != nil {
		return nil, "", ErrProtocol
	}
	return &data, writer.FormDataContentType(), nil
}

// Format определяет формат по исходному имени или MIME метаданным.
func Format(name, mediaType string) string {
	typ, _, _ := mime.ParseMediaType(mediaType)
	switch typ {
	case "audio/ogg", "audio/opus", "application/ogg":
		return "ogg"
	case "audio/mpeg", "audio/mp3":
		return "mp3"
	case "audio/mp4", "audio/m4a", "audio/x-m4a":
		return "m4a"
	case "audio/wav", "audio/x-wav", "audio/wave":
		return "wav"
	}
	extension := strings.ToLower(strings.TrimPrefix(path.Ext(name), "."))
	if extension == "opus" {
		return "ogg"
	}
	if extension == "" && typ == "text/plain" {
		return "txt"
	}
	return extension
}
