//go:build integration

package e2e_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/filestore"
	llmopenai "keepquick/internal/adapter/llm/openai"
	"keepquick/internal/adapter/speech/yandex"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func TestRealProviderProtocolFullPath(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stt/v3/recognizeFileAsync":
			_, _ = io.WriteString(w, `{"id":"op-1","done":false}`)
		case "/operations/op-1":
			_, _ = io.WriteString(w, `{"id":"op-1","done":true}`)
		case "/stt/v3/getRecognition":
			_, _ = io.WriteString(w, `{"result":{"final":{"alternatives":[{"text":"Обсудили релиз"}]}}}`)
		case "/chat/completions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model": "actual-summary-model",
				"choices": []any{map[string]any{"message": map[string]string{
					"content": `{"title":"Встреча","text":"Согласовали релиз"}`,
				}}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	f := newE2EFixtureWithProviders(t, func(files *filestore.LocalFileStore) (usecase.SpeechRecognizer, usecase.LLM) {
		return yandex.New(files, server.Client(), yandex.Options{
				SpeechURL: server.URL, OperationsURL: server.URL, Model: "general",
			}),
			llmopenai.New(server.Client(), server.URL, "local-test-key", "chosen-summary-model")
	})
	f.runWorker(t)
	user, err := f.users.RegisterUser(t.Context(), domain.PlatformTelegram, "e2e-real-protocol")
	require.NoError(t, err)
	recording := "RIFF\x00\x00\x00\x00WAVEaudio fixture"
	res, err := f.upload.UploadMeeting(t.Context(), user.ID, usecase.UploadInput{
		SourceName: "short.wav", Format: "wav", MIME: "audio/wav",
		DeclaredSize: int64(len(recording)), Content: strings.NewReader(recording),
	})
	require.NoError(t, err)
	f.waitStatus(t, res.ID, domain.StatusCompleted)

	var speech, speechModel, llm, llmModel string
	require.NoError(t, f.pool.QueryRow(t.Context(),
		`SELECT t.provider, t.model, s.provider, s.model
		 FROM transcripts t JOIN summaries s USING (meeting_id) WHERE t.meeting_id=$1`,
		res.ID).Scan(&speech, &speechModel, &llm, &llmModel))
	require.Equal(t, "yandex", speech)
	require.Equal(t, "general", speechModel)
	require.Equal(t, "openai", llm)
	require.Equal(t, "actual-summary-model", llmModel)
}
