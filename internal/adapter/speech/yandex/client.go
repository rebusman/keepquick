// Package yandex реализует асинхронный протокол SpeechKit v3.
package yandex

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

const (
	defaultSpeechURL     = "https://stt.api.cloud.yandex.net"
	defaultOperationsURL = "https://operation.api.cloud.yandex.net"
)

// AudioSource открывает сохранённую запись по системному ключу.
type AudioSource interface {
	Open(context.Context, string) (io.ReadCloser, error)
}

// Options задаёт параметры SpeechKit. URL можно переопределять в контрактных тестах.
type Options struct {
	APIKey, FolderID, Model  string
	SpeechURL, OperationsURL string
	MaxResponseBytes         int64
}

// Client отправляет запись и читает состояние и результат операции.
type Client struct {
	audio AudioSource
	http  *http.Client
	opts  Options
}

// New собирает клиент с переданным HTTP-таймаутом и отключает перенаправления.
func New(audio AudioSource, client *http.Client, opts Options) *Client {
	if opts.SpeechURL == "" {
		opts.SpeechURL = defaultSpeechURL
	}
	if opts.OperationsURL == "" {
		opts.OperationsURL = defaultOperationsURL
	}
	if opts.MaxResponseBytes <= 0 {
		opts.MaxResponseBytes = usecase.DefaultMaxResponseBytes
	}
	httpClient := *client
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{audio: audio, http: &httpClient, opts: opts}
}

type recognition struct {
	Model       string      `json:"model"`
	AudioFormat audioFormat `json:"audioFormat"`
}

type audioFormat struct {
	ContainerAudio containerAudio `json:"containerAudio"`
}

type containerAudio struct {
	Type string `json:"containerAudioType"`
}

type operation struct {
	ID    string          `json:"id"`
	Done  bool            `json:"done"`
	Error json.RawMessage `json:"error"`
}

// Submit передаёт байты из закрытого хранилища и возвращает ID операции.
func (c *Client) Submit(ctx context.Context, audio domain.AudioRef) (usecase.SpeechOperation, error) {
	format := speechKitFormat(audio.Format)
	if format == "" {
		return usecase.SpeechOperation{}, domain.ErrUnsupportedFormat
	}
	recording, err := c.audio.Open(ctx, audio.Key)
	if err != nil {
		return usecase.SpeechOperation{}, fmt.Errorf("speechkit: open audio: %w", err)
	}
	defer recording.Close()
	audioBytes, err := io.ReadAll(recording)
	if err != nil {
		return usecase.SpeechOperation{}, fmt.Errorf("speechkit: read audio: %w", err)
	}
	body, err := json.Marshal(struct {
		Content []byte      `json:"content"`
		Model   recognition `json:"recognitionModel"`
	}{
		Content: audioBytes,
		Model: recognition{
			Model: c.opts.Model, AudioFormat: audioFormat{ContainerAudio: containerAudio{Type: format}},
		},
	})
	if err != nil {
		return usecase.SpeechOperation{}, fmt.Errorf("speechkit: encode request: %w", err)
	}
	resp, err := c.request(ctx, http.MethodPost, c.opts.SpeechURL+"/stt/v3/recognizeFileAsync", bytes.NewReader(body))
	if err != nil {
		return usecase.SpeechOperation{}, err
	}
	defer resp.Body.Close()
	op, err := decodeOperation(resp.Body)
	return usecase.SpeechOperation{ID: op.ID, Completed: op.Done}, err
}

// Status проверяет завершение асинхронной операции.
func (c *Client) Status(ctx context.Context, id string) (bool, error) {
	resp, err := c.request(ctx, http.MethodGet, c.opts.OperationsURL+"/operations/"+url.PathEscape(id), nil)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	op, err := decodeOperation(resp.Body)
	return op.Done, err
}

// Result читает финальные фрагменты потока распознавания в порядке получения.
func (c *Client) Result(ctx context.Context, id string) (domain.Transcript, error) {
	query := url.Values{"operationId": {id}}
	resp, err := c.request(ctx, http.MethodGet, c.opts.SpeechURL+"/stt/v3/getRecognition?"+query.Encode(), nil)
	if err != nil {
		return domain.Transcript{}, err
	}
	defer resp.Body.Close()
	text, err := decodeResult(resp.Body)
	if err != nil {
		return domain.Transcript{}, err
	}
	return domain.Transcript{Text: text, Provider: "yandex", Model: c.opts.Model}, nil
}

func (c *Client) request(ctx context.Context, method, endpoint string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, errors.New("speechkit: invalid endpoint")
	}
	req.Header.Set("Authorization", "Api-Key "+c.opts.APIKey)
	req.Header.Set("X-Folder-Id", c.opts.FolderID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
			return nil, fmt.Errorf("speechkit: %w", ctxErr)
		}
		if cause, ok := errors.AsType[net.Error](err); ok && cause.Timeout() {
			return nil, fmt.Errorf("speechkit: request: %w", usecase.ErrProviderTimeout)
		}
		return nil, fmt.Errorf("speechkit: request: %w", usecase.ErrUnavailable)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		providerErr := usecase.ClassifyHTTPError(resp.StatusCode, resp.Header.Get("Retry-After"))
		return nil, fmt.Errorf("speechkit: HTTP %d: %w", resp.StatusCode, providerErr)
	}
	resp.Body = limitedBody{Reader: usecase.LimitResponse(resp.Body, c.opts.MaxResponseBytes), Closer: resp.Body}
	return resp, nil
}

type limitedBody struct {
	io.Reader
	io.Closer
}

func decodeOperation(r io.Reader) (operation, error) {
	var op operation
	raw, err := io.ReadAll(r)
	if err == nil {
		err = json.Unmarshal(raw, &op)
	}
	if err != nil {
		return operation{}, fmt.Errorf("speechkit: operation: %w", usecase.ClassifyBodyError(err))
	}
	if op.ID == "" {
		return operation{}, fmt.Errorf("speechkit: operation: %w", usecase.ErrInvalidResponse)
	}
	if len(op.Error) > 0 && string(op.Error) != "null" {
		return operation{}, fmt.Errorf("speechkit: %w", usecase.ErrSpeechOperationFailed)
	}
	return op, nil
}

func decodeResult(r io.Reader) (string, error) {
	var parts []string
	seen := false
	decoder := json.NewDecoder(r)
	for {
		var event struct {
			Result *struct {
				Final struct {
					Alternatives []struct {
						Text string `json:"text"`
					} `json:"alternatives"`
				} `json:"final"`
			} `json:"result"`
		}
		switch err := decoder.Decode(&event); {
		case errors.Is(err, io.EOF):
			if !seen {
				return "", fmt.Errorf("speechkit: empty response: %w", usecase.ErrInvalidResponse)
			}
			return strings.Join(parts, " "), nil
		case err != nil:
			return "", fmt.Errorf("speechkit: recognition: %w", usecase.ClassifyBodyError(err))
		case event.Result == nil:
			return "", fmt.Errorf("speechkit: recognition: %w", usecase.ErrInvalidResponse)
		}
		seen = true
		if alternatives := event.Result.Final.Alternatives; len(alternatives) > 0 && alternatives[0].Text != "" {
			parts = append(parts, alternatives[0].Text)
		}
	}
}

func speechKitFormat(format string) string {
	switch format {
	case "ogg":
		return "OGG_OPUS"
	case "mp3":
		return "MP3"
	case "wav":
		return "WAV"
	default:
		return ""
	}
}

var _ usecase.AsyncSpeechRecognizer = (*Client)(nil)
