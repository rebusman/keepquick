package openai_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/llm/openai"
	"keepquick/internal/usecase"
)

func TestChatCompletionContracts(t *testing.T) {
	tests := []struct {
		name, input, output string
		answer, invalid     bool
	}{
		{name: "summary", input: "интервью", output: `{"title":"Встреча","text":"Обсудили релиз","key_points":[]}`},
		{name: "answer", input: "Когда релиз?", output: "В среду.", answer: true},
		{name: "invalid summary", input: "материалы", output: `{"title":"Встреча"}`, invalid: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			received := make(chan map[string]json.RawMessage, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload map[string]json.RawMessage
				if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" ||
					r.Header.Get("Authorization") != "Bearer test-key" ||
					json.NewDecoder(r.Body).Decode(&payload) != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				received <- payload
				_ = json.NewEncoder(w).Encode(map[string]any{
					"model":   "actual-model",
					"choices": []any{map[string]any{"message": map[string]string{"content": tt.output}}},
				})
			}))
			defer server.Close()
			client := openai.New(server.Client(), server.URL+"/v1", "test-key", "selected-model")
			if tt.answer {
				answer, err := client.Answer(t.Context(), tt.input,
					[]usecase.ContextDoc{{MeetingID: 42, Text: "Релиз в среду"}})
				require.NoError(t, err)
				require.Equal(t, tt.output, answer)
			} else {
				summary, err := client.Summarize(t.Context(), tt.input)
				if tt.invalid {
					require.ErrorIs(t, err, usecase.ErrInvalidResponse)
				} else {
					require.NoError(t, err)
					require.Equal(t, "Встреча", summary.Title)
					require.Equal(t, "Обсудили релиз", summary.Text)
					require.Equal(t, "openai", summary.Provider)
					require.Equal(t, "actual-model", summary.Model)
				}
			}
			payload := <-received
			require.JSONEq(t, `"selected-model"`, string(payload["model"]))
			require.Contains(t, string(payload["messages"]), tt.input)
			if tt.answer {
				require.NotContains(t, payload, "response_format")
				require.Contains(t, string(payload["messages"]), "Релиз в среду")
				require.Contains(t, string(payload["messages"]), `\"meeting_id\":42`)
			} else {
				require.JSONEq(t, `{"type":"json_object"}`, string(payload["response_format"]))
			}
		})
	}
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
		{http.StatusUnprocessableEntity, "", usecase.ErrUnsupportedInput},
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
			client := openai.New(server.Client(), server.URL, "test-key", "selected-model")
			_, err := client.Summarize(t.Context(), "recording")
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
	client := openai.New(&http.Client{}, "https://example.invalid/v1", "test-key", "selected-model")
	_, err := client.Summarize(ctx, "recording")
	require.ErrorIs(t, err, usecase.ErrProviderTimeout)
}

// заголовки пришли, тело задержалось до дедлайна — это timeout, не невалидный ответ.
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
	client := openai.New(server.Client(), server.URL, "test-key", "selected-model")

	_, err := client.Summarize(ctx, "recording")
	require.ErrorIs(t, err, usecase.ErrProviderTimeout)
	require.NotErrorIs(t, err, usecase.ErrInvalidResponse)
}

// состав запроса: вопрос и только переданные материалы с ID встреч.
func TestAnswerForwardsGivenMaterials(t *testing.T) {
	received := make(chan map[string]json.RawMessage, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]json.RawMessage
		if json.NewDecoder(r.Body).Decode(&payload) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- payload
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ответ"}}]}`))
	}))
	defer server.Close()
	client := openai.New(server.Client(), server.URL, "test-key", "selected-model")
	docs := []usecase.ContextDoc{{MeetingID: 1, Text: "выжимка"}, {MeetingID: 2, Text: "фрагмент"}}
	answer, err := client.Answer(t.Context(), "вопрос", docs)
	require.NoError(t, err)
	require.Equal(t, "ответ", answer)

	var messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	payload := <-received
	require.NoError(t, json.Unmarshal(payload["messages"], &messages))
	require.Len(t, messages, 2)
	var input struct {
		Question  string `json:"question"`
		Materials []struct {
			MeetingID int64  `json:"meeting_id"`
			Text      string `json:"text"`
		} `json:"materials"`
	}
	require.NoError(t, json.Unmarshal([]byte(messages[1].Content), &input))
	require.Equal(t, "вопрос", input.Question)
	require.Len(t, input.Materials, len(docs))
	for i, doc := range docs {
		require.Equal(t, doc.MeetingID, input.Materials[i].MeetingID)
		require.Equal(t, doc.Text, input.Materials[i].Text)
	}
}

// ошибка без текстов, токенов и тела ответа.
func TestAnswerErrorContract(t *testing.T) {
	const question = "секретный вопрос про релиз"
	const material = "материал встречи про миграцию"
	calls := make(chan struct{}, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls <- struct{}{}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"` + question + " " + material + ` test-key"}`))
	}))
	defer server.Close()
	client := openai.New(server.Client(), server.URL, "test-key", "selected-model")
	_, err := client.Answer(t.Context(), question, []usecase.ContextDoc{{MeetingID: 1, Text: material}})
	require.ErrorIs(t, err, usecase.ErrUnavailable)
	require.Len(t, calls, 1, "клиент не повторяет запрос сам")
	require.NotContains(t, err.Error(), question)
	require.NotContains(t, err.Error(), material)
	require.NotContains(t, err.Error(), "test-key")
}

// таймаут и невалидный ответ для вопроса.
func TestAnswerDeadlineAndInvalidBody(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancel()
	client := openai.New(&http.Client{}, "https://example.invalid/v1", "test-key", "selected-model")
	_, err := client.Answer(ctx, "вопрос", []usecase.ContextDoc{{MeetingID: 1, Text: "материал"}})
	require.ErrorIs(t, err, usecase.ErrProviderTimeout)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`broken JSON`))
	}))
	defer server.Close()
	client = openai.New(server.Client(), server.URL, "test-key", "selected-model")
	_, err = client.Answer(t.Context(), "вопрос", []usecase.ContextDoc{{MeetingID: 1, Text: "материал"}})
	require.ErrorIs(t, err, usecase.ErrInvalidResponse)
}

func TestOversizedResponseRejected(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]string{"content": strings.Repeat("я", 4096)}}},
		})
	}))
	defer server.Close()
	client := openai.New(server.Client(), server.URL, "key", "model").WithMaxResponseBytes(1024)
	_, err := client.Answer(t.Context(), "вопрос", []usecase.ContextDoc{{MeetingID: 1, Text: "текст"}})
	require.ErrorIs(t, err, usecase.ErrInvalidResponse)
	require.ErrorIs(t, err, usecase.ErrResponseTooLarge)
}

func TestNotFoundIsConfigurationError(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client := openai.New(server.Client(), server.URL, "key", "model")
	_, err := client.Answer(t.Context(), "вопрос", nil)
	require.ErrorIs(t, err, usecase.ErrProviderConfig)
}

func TestLLMResponseTooLarge(t *testing.T) {
	const body = `{"choices":[{"message":{"content":"yes"}}]}`
	for _, suffix := range []string{"", "   "} {
		server := httptest.NewServer(
			http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body + suffix)) }),
		)
		t.Cleanup(server.Close)
		client := openai.New(server.Client(), server.URL, "key", "model")
		limit := int64(len(body + suffix))
		_, err := client.WithMaxResponseBytes(limit).Answer(t.Context(), "question", nil)
		require.NoError(t, err)
		_, err = client.WithMaxResponseBytes(limit-1).Answer(t.Context(), "question", nil)
		require.ErrorIs(t, err, usecase.ErrResponseTooLarge)
	}
}
