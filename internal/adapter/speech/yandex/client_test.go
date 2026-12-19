package yandex_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/speech/yandex"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type source struct{}

func (source) Open(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("wave")), nil
}

func TestProviderErrorContract(t *testing.T) {
	tests := []struct {
		status int
		body   string
		want   error
	}{
		{http.StatusTooManyRequests, "", usecase.ErrRateLimited},
		{http.StatusRequestTimeout, "", usecase.ErrProviderTimeout},
		{http.StatusGatewayTimeout, "", usecase.ErrUnavailable},
		{http.StatusUnauthorized, "", usecase.ErrProviderAuth},
		{http.StatusUnsupportedMediaType, "", usecase.ErrUnsupportedInput},
		{http.StatusBadGateway, "", usecase.ErrUnavailable},
		{http.StatusOK, "broken JSON", usecase.ErrInvalidResponse},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			calls := make(chan struct{}, 10)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls <- struct{}{}
				w.Header().Set("Retry-After", "15")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer server.Close()
			client := yandex.New(source{}, server.Client(), yandex.Options{
				SpeechURL: server.URL, OperationsURL: server.URL,
			})
			_, err := client.Status(t.Context(), "op-1")
			require.ErrorIs(t, err, tt.want)
			require.Len(t, calls, 1)
			if tt.status == http.StatusTooManyRequests {
				var limit usecase.RateLimitError
				require.ErrorAs(t, err, &limit)
				require.Equal(t, 15*time.Second, limit.Delay)
			}
		})
	}
}

func TestExpiredProviderDeadline(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancel()
	client := yandex.New(source{}, &http.Client{}, yandex.Options{})
	_, err := client.Status(ctx, "op-1")
	require.ErrorIs(t, err, usecase.ErrProviderTimeout)
}

// заголовки пришли, тело задержалось до дедлайна — это timeout.
func TestBodyStallAfterHeadersIsTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-release
	}))
	defer server.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	client := yandex.New(source{}, server.Client(), yandex.Options{SpeechURL: server.URL, OperationsURL: server.URL})

	_, err := client.Status(ctx, "op-1")
	require.ErrorIs(t, err, usecase.ErrProviderTimeout)
	require.NotErrorIs(t, err, usecase.ErrInvalidResponse)
}

func TestSpeechKitContract(t *testing.T) {
	var submit map[string]json.RawMessage
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Api-Key test-key" || r.Header.Get("X-Folder-Id") != "test-folder" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/stt/v3/recognizeFileAsync":
			if json.NewDecoder(r.Body).Decode(&submit) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, `{"id":"op-1","done":false}`)
		case r.Method == http.MethodGet && r.URL.Path == "/operations/op-1":
			_, _ = io.WriteString(w, `{"id":"op-1","done":true}`)
		case r.Method == http.MethodGet && r.URL.Path == "/stt/v3/getRecognition" && r.URL.Query().Get("operationId") == "op-1":
			_, _ = io.WriteString(w, `{"result":{"final":{"alternatives":[{"text":"first"},{"text":"other"}]}}}
{"result":{"final":{"alternatives":[{"text":"second"}]}}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client := yandex.New(source{}, server.Client(), yandex.Options{
		APIKey: "test-key", FolderID: "test-folder", Model: "general", SpeechURL: server.URL, OperationsURL: server.URL,
	})
	op, err := client.Submit(t.Context(), domain.AudioRef{Key: "system-key", Format: "wav"})
	require.NoError(t, err)
	require.Equal(t, "op-1", op.ID)
	require.False(t, op.Completed)
	require.JSONEq(t, `"d2F2ZQ=="`, string(submit["content"]))
	require.JSONEq(t, `{"model":"general","audioFormat":{"containerAudio":{"containerAudioType":"WAV"}}}`,
		string(submit["recognitionModel"]))
	done, err := client.Status(t.Context(), op.ID)
	require.NoError(t, err)
	require.True(t, done)
	transcript, err := client.Result(t.Context(), op.ID)
	require.NoError(t, err)
	require.Equal(t, domain.Transcript{Text: "first second", Provider: "yandex", Model: "general"}, transcript)
}

func TestSpeechResponseTooLarge(t *testing.T) {
	const body = `{"id":"op-1","done":true}`
	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }),
	)
	defer server.Close()
	client := yandex.New(
		source{},
		server.Client(),
		yandex.Options{OperationsURL: server.URL, MaxResponseBytes: int64(len(body) - 1)},
	)
	_, err := client.Status(t.Context(), "op-1")
	require.ErrorIs(t, err, usecase.ErrResponseTooLarge)
}
