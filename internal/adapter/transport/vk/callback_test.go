package vk_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport"
	"keepquick/internal/adapter/transport/vk"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type handler func(context.Context, command.Request) command.Response

func (h handler) Handle(ctx context.Context, req command.Request) command.Response {
	return h(ctx, req)
}

func callback(t *testing.T, bot *vk.Bot, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	bot.ServeHTTP(
		rec,
		httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/vk/callback", strings.NewReader(body)),
	)
	return rec
}

func TestVKIgnoresGroupMessage(t *testing.T) {
	called := false
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		called = true
		return command.Response{}
	}), vk.Options{Secret: "valid", CommandTimeout: time.Second})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","object":{
		"message":{"from_id":12,"peer_id":2000000001,"text":"load standup.ogg"}
	}}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "ok", rec.Body.String())
	require.False(t, called, "group event reached the command handler")
}

func TestVKVoiceTakesPriorityOverDocument(t *testing.T) {
	var received *command.Attachment
	bot := vk.New(handler(func(_ context.Context, req command.Request) command.Response {
		received = req.Attachment
		return command.Response{}
	}), vk.Options{Secret: "valid", CommandTimeout: time.Second})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","object":{"message":{
		"from_id":12,"peer_id":12,"text":"help","attachments":[
			{"type":"doc","doc":{"title":"other.pdf","ext":"pdf"}},
			{"type":"audio_message","audio_message":{"link_ogg":"https://example.com/recording.ogg"}}
		]}}}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, received)
	require.True(t, received.Voice, "document took priority over voice")
	require.Equal(t, "ogg", received.Format, "selected the wrong attachment")
}

func TestVKCallbackAuthenticatesBeforeDispatch(t *testing.T) {
	called := 0
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		called++
		return command.Response{}
	}), vk.Options{Secret: "valid", Confirmation: "callback-code", CommandTimeout: time.Second})
	for _, test := range []struct {
		body   string
		status int
		answer string
	}{
		{`{"type":"confirmation","secret":"valid"}`, 200, "callback-code"},
		{`{"type":"confirmation","secret":"invalid"}`, 403, ""},
		{`{"type":"confirmation"}`, 403, ""},
		{`{"type":"message_new","secret":"invalid","object":{"message":{"from_id":12}}}`, 403, ""},
		{`{"type":"message_new","object":{"message":{"from_id":12}}}`, 403, ""},
		{`{"type":"message_new","secret":"valid"}`, 400, ""},
		{`{"type":"confirmation","secret":"valid"`, 400, ""},
		{`{"type":"message_event","secret":"valid"}`, 200, "ok"},
	} {
		rec := callback(t, bot, test.body)
		require.Equal(t, test.status, rec.Code, test.body)
		require.Equal(t, test.answer, rec.Body.String(), test.body)
	}
	require.Zero(t, called)
}

func TestVKAttachmentsAndReplies(t *testing.T) {
	for _, kind := range []string{"audio_message", "doc", "audio"} {
		t.Run(kind, func(t *testing.T) {
			api := make(chan string, 3)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/voice.ogg", "/doc.ogg", "/audio.mp3":
					api <- r.URL.Path
					_, _ = io.WriteString(w, "sample")
				case "/messages.send":
					api <- r.FormValue("peer_id") + ":" + r.FormValue("message")
					_, _ = io.WriteString(w, `{"response":42}`)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			expectedFormat, expectedName, route := "ogg", "", "/voice.ogg"
			item := fmt.Sprintf(`"link_ogg":"%s/voice.ogg"`, srv.URL)
			switch kind {
			case "doc":
				expectedName, route = "recording.ogg", "/doc.ogg"
				item = fmt.Sprintf(`"title":"recording.ogg","ext":"ogg","size":6,"url":"%s/doc.ogg"`, srv.URL)
			case "audio":
				expectedFormat, expectedName, route = "mp3", "recording", "/audio.mp3"
				item = fmt.Sprintf(`"title":"recording","url":"%s/audio.mp3"`, srv.URL)
			}
			bot := vk.New(handler(func(ctx context.Context, req command.Request) command.Response {
				require.Equal(t, domain.PlatformVK, req.Platform)
				require.Equal(t, "123", req.ExternalID)
				require.Equal(t, "event-19", req.SourceEventID)
				require.Equal(t, expectedName, req.Attachment.Name)
				require.Equal(t, expectedFormat, req.Attachment.Format)
				stream, err := req.Attachment.Open(ctx)
				require.NoError(t, err)
				body, err := io.ReadAll(stream)
				require.NoError(t, err)
				require.NoError(t, stream.Close())
				require.Equal(t, "sample", string(body))
				return command.Response{Parts: []string{"первая", "вторая"}}
			}), vk.Options{Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(), Downloads: srv.Client(),
				CommandTimeout: time.Second})
			payload := fmt.Sprintf(`{"type":"message_new","secret":"valid","event_id":"event-19",
     "object":{"message":{"from_id":123,"peer_id":123,"attachments":[{"type":"%s","%s":{%s}}]}}}`, kind, kind, item)
			rec := callback(t, bot, payload)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, "ok", rec.Body.String())
			require.Equal(t, route, <-api)
			require.Equal(t, "123:первая", <-api)
			require.Equal(t, "123:вторая", <-api)
		})
	}
}

func TestVKRequestsRetryOnTransientDeliveryFailure(t *testing.T) {
	var sends atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sends.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	var commands atomic.Int32
	bot := vk.New(handler(func(ctx context.Context, _ command.Request) command.Response {
		commands.Add(1)
		<-ctx.Done()
		return command.Response{Parts: []string{"Не удалось выполнить команду"}}
	}), vk.Options{
		Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(),
		CommandTimeout: 20 * time.Millisecond, SendTimeout: time.Second,
	})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.EqualValues(t, 1, commands.Load())
	require.EqualValues(t, 1, sends.Load(), "reply must be sent despite the command timeout")
}

func TestVKDeliveryFailureStatus(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		want   int
	}{
		{"server error", http.StatusInternalServerError, "", http.StatusServiceUnavailable},
		{"http rate limit", http.StatusTooManyRequests, "", http.StatusServiceUnavailable},
		{"http request timeout", http.StatusRequestTimeout, "", http.StatusServiceUnavailable},
		{"api too many requests", http.StatusOK, `{"error":{"error_code":6}}`, http.StatusServiceUnavailable},
		{"http forbidden", http.StatusForbidden, "", http.StatusOK},
		{"api invalid token", http.StatusOK, `{"error":{"error_code":5}}`, http.StatusOK},
		{"api group auth", http.StatusOK, `{"error":{"error_code":27}}`, http.StatusOK},
		{"api app auth", http.StatusOK, `{"error":{"error_code":28}}`, http.StatusOK},
		{"api permission denied", http.StatusOK, `{"error":{"error_code":7}}`, http.StatusOK},
		{"api bad param", http.StatusOK, `{"error":{"error_code":100}}`, http.StatusOK},
		{"api blocked user", http.StatusOK, `{"error":{"error_code":901}}`, http.StatusOK},
		{"api user privacy", http.StatusOK, `{"error":{"error_code":902}}`, http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer srv.Close()
			bot := vk.New(handler(func(context.Context, command.Request) command.Response {
				return command.Response{Parts: []string{"ответ"}}
			}), vk.Options{
				Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second,
			})
			rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
				"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
			require.Equal(t, test.want, rec.Code)
		})
	}
}

func TestVKRequestsRetryOnRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "/moved")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	client := srv.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		return command.Response{Parts: []string{"ответ"}}
	}), vk.Options{
		Token: "local", Secret: "valid", BaseURL: srv.URL, Client: client, CommandTimeout: time.Second,
	})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code,
		"temporary redirect must ask VK to retry, not ack the event")
}

func TestVKAcknowledgesOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("x", 200))
	}))
	defer srv.Close()
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		return command.Response{Parts: []string{"ответ"}}
	}), vk.Options{
		Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(),
		CommandTimeout: time.Second, MaxResponseBytes: 64,
	})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
	require.Equal(t, http.StatusOK, rec.Code,
		"oversized response is permanent: retrying cannot shrink it")
}

func TestVKSendNotification(t *testing.T) {
	t.Run("one message per part with random_id", func(t *testing.T) {
		type sent struct{ peer, text, randomID, token string }
		api := make(chan sent, 3)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/messages.send" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			api <- sent{r.FormValue("peer_id"), r.FormValue("message"), r.FormValue("random_id"), r.FormValue("access_token")}
			_, _ = io.WriteString(w, `{"response":42}`)
		}))
		defer srv.Close()
		bot := vk.New(handler(func(context.Context, command.Request) command.Response {
			t.Fatal("Send must not run the command handler")
			return command.Response{}
		}), vk.Options{Token: "local", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second})

		require.NoError(t, bot.Send(t.Context(), "123", command.Response{Parts: []string{"первая", "вторая"}}))
		for _, want := range []string{"первая", "вторая"} {
			got := <-api
			require.Equal(t, "local", got.token)
			require.Equal(t, "123", got.peer)
			require.Equal(t, want, got.text)
			id, err := strconv.ParseInt(got.randomID, 10, 64)
			require.NoError(t, err, "random_id must be present and numeric")
			require.Positive(t, id)
		}
	})

	t.Run("api error is not retried and token stays out of logs", func(t *testing.T) {
		var calls atomic.Int32
		var buf bytes.Buffer
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			_, _ = io.WriteString(w, `{"error":{"error_code":5}}`)
		}))
		defer srv.Close()
		bot := vk.New(handler(func(context.Context, command.Request) command.Response {
			t.Fatal("Send must not run the command handler")
			return command.Response{}
		}), vk.Options{
			Token: "local", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second,
			Logger: slog.New(slog.NewJSONHandler(&buf, nil)),
		})

		err := bot.Send(t.Context(), "123", command.Response{Parts: []string{"текст уведомления"}})
		require.Error(t, err)
		require.EqualValues(t, 1, calls.Load(), "notification delivery must not retry")
		require.NotContains(t, buf.String(), "local")
		require.NotContains(t, buf.String(), "текст уведомления")
	})
}

func TestVKSendsRemainingPartsAfterOversizedConfirmation(t *testing.T) {
	var mu sync.Mutex
	var texts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		texts = append(texts, r.FormValue("message"))
		mu.Unlock()
		_, _ = io.WriteString(w, `{"response":42,"padding":"`+strings.Repeat("x", 200)+`"}`)
	}))
	defer srv.Close()
	bot := vk.New(nil, vk.Options{
		Token: "local", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second, MaxResponseBytes: 64,
	})
	err := bot.Send(t.Context(), "123", command.Response{Parts: []string{"первая", "вторая"}})
	require.ErrorIs(t, err, transport.ErrResponseTooLarge, "overflow stays visible to the caller")
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"первая", "вторая"}, texts)
}

func TestVKRedeliveryUsesSameRandomIDs(t *testing.T) {
	type sent struct{ text, randomID string }
	var mu sync.Mutex
	var sends []sent
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/messages.send" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		mu.Lock()
		sends = append(sends, sent{r.FormValue("message"), r.FormValue("random_id")})
		mu.Unlock()
		_, _ = io.WriteString(w, `{"response":42}`)
	}))
	defer srv.Close()
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		return command.Response{Parts: []string{"первая", "вторая"}}
	}), vk.Options{
		Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second,
	})
	for _, eventID := range []string{"event-77", "event-77", "event-78"} {
		payload := `{"type":"message_new","secret":"valid","event_id":"` + eventID + `",
			"object":{"message":{"from_id":123,"peer_id":123,"text":"help"}}}`
		rec := callback(t, bot, payload)
		require.Equal(t, http.StatusOK, rec.Code)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, sends, 6)
	require.Equal(t, []string{"первая", "вторая", "первая", "вторая", "первая", "вторая"}, []string{
		sends[0].text, sends[1].text, sends[2].text, sends[3].text, sends[4].text, sends[5].text,
	})
	require.Equal(t, sends[0].randomID, sends[2].randomID)
	require.Equal(t, sends[1].randomID, sends[3].randomID)
	require.NotEqual(t, sends[0].randomID, sends[1].randomID)
	require.NotEqual(t, sends[0].randomID, sends[4].randomID)
}

func TestVKPendingReservationRequestsRetry(t *testing.T) {
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		return command.Response{RetryLater: true}
	}), vk.Options{Secret: "valid", CommandTimeout: time.Second})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

func TestVKEmptyReplyAcknowledgesEvent(t *testing.T) {
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		return command.Response{}
	}), vk.Options{Secret: "valid", CommandTimeout: time.Second})
	rec := callback(t, bot, `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "ok", rec.Body.String())
}

type replayUsers struct{}

func (replayUsers) RegisterUser(context.Context, domain.Platform, string) (domain.User, error) {
	return domain.User{ID: 17}, nil
}

type replayEvents struct {
	admissions int
	reply      *usecase.CommandReply
}

func (e *replayEvents) ClaimCommand(
	_ context.Context,
	_ int64,
	_ string,
	_ time.Duration,
) (usecase.CommandClaim, error) {
	if e.reply != nil {
		return usecase.CommandClaim{Reply: e.reply}, nil
	}
	e.admissions++
	return usecase.CommandClaim{Admitted: true}, nil
}

func (e *replayEvents) CompleteCommand(
	_ context.Context,
	_ int64,
	_ string,
	_ time.Time,
	reply usecase.CommandReply,
) error {
	e.reply = &reply
	return nil
}

func TestVKRedeliveryAfterSendFailureReplaysSavedReply(t *testing.T) {
	var mu sync.Mutex
	var randomIDs []string
	fail := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		randomIDs = append(randomIDs, r.FormValue("random_id"))
		if fail {
			fail = false
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, `{"response":42}`)
	}))
	defer srv.Close()
	events := &replayEvents{}
	bot := vk.New(command.New(replayUsers{}, nil, nil, nil, nil, nil, command.Options{
		Delivery: usecase.NewCommandDelivery(events),
	}), vk.Options{
		Token: "local", Secret: "valid", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second,
	})
	payload := `{"type":"message_new","secret":"valid","event_id":"e1",
		"object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`
	require.Equal(t, http.StatusServiceUnavailable, callback(t, bot, payload).Code)
	require.Equal(t, http.StatusOK, callback(t, bot, payload).Code)
	require.Equal(t, 1, events.admissions, "redelivery must replay the saved reply, not re-run the command")
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, randomIDs, 2)
	require.Equal(t, randomIDs[0], randomIDs[1], "redelivery must reuse random_id so VK deduplicates the reply")
}

func TestVKShutdownCancelsSend(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var sends atomic.Int32
	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { sends.Add(1); w.WriteHeader(http.StatusOK) }),
	)
	defer srv.Close()
	bot := vk.New(handler(func(context.Context, command.Request) command.Response {
		cancel()
		return command.Response{Parts: []string{"test"}}
	}), vk.Options{Client: srv.Client(), BaseURL: srv.URL, CommandTimeout: time.Second, Secret: "valid"})
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/vk/callback", strings.NewReader(
		`{"type":"message_new","secret":"valid","event_id":"id","object":{"message":{"from_id":5,"peer_id":5,"text":"help"}}}`,
	))
	bot.ServeHTTP(httptest.NewRecorder(), req)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.Zero(t, sends.Load())
}
