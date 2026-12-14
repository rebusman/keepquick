package telegram_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/domain"
)

type handler func(context.Context, command.Request) command.Response

func (h handler) Handle(ctx context.Context, req command.Request) command.Response {
	return h(ctx, req)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestTelegramIgnoresGroupMessage(t *testing.T) {
	called := false
	bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
		called = true
		return command.Response{}
	}), telegram.Options{CommandTimeout: time.Second})
	var update telegram.Update
	require.NoError(t, json.Unmarshal([]byte(`{"update_id":8,"message":{
		"chat":{"id":-123,"type":"supergroup"},"from":{"id":321},"text":"load standup.ogg"
	}}`), &update))
	require.NoError(t, bot.HandleUpdate(t.Context(), update))
	require.False(t, called, "group event reached the command handler")
}

func TestTelegramPollsDuringDeliveryRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		api := &retryPollAPI{cancel: cancel}
		var commands atomic.Int32
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			commands.Add(1)
			return command.Response{Parts: []string{"Ответ"}}
		}), telegram.Options{Token: "token", Client: &http.Client{Transport: api}, CommandTimeout: time.Second})
		bot.Run(ctx)
		require.True(t, api.secondDelivered.Load(), "another user's command stalled during delivery retry")
		require.False(t, api.premature, "offset advanced past an undelivered reply")
		require.True(t, api.acknowledged, "both updates should be acknowledged after delivery")
		require.EqualValues(t, 2, commands.Load(), "repeated polls must not re-run a command")
	})
}

func TestTelegramRunsBufferedCommandWhenPollingFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		pollFailed := make(chan struct{})
		replies := make(chan string, 2)
		polls := 0
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			code, body := http.StatusOK, `{"ok":true}`
			if req.URL.Path == "/bottoken/getUpdates" {
				polls++
				switch polls {
				case 1:
					body = `{"ok":true,"result":[
						{"update_id":8,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"help"}},
						{"update_id":9,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"list"}}
					]}`
				case 2:
					close(pollFailed)
					code = http.StatusTooManyRequests
					body = `{"ok":false,"error_code":429,"parameters":{"retry_after":60}}`
				default:
					code, body = http.StatusBadGateway, `{"ok":false}`
				}
			} else {
				select {
				case <-pollFailed:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
				replies <- req.FormValue("text")
			}
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		bot := telegram.New(handler(func(_ context.Context, req command.Request) command.Response {
			return command.Response{Parts: []string{req.Text}}
		}), telegram.Options{Token: "token", Client: client, CommandTimeout: 3 * time.Second})
		bot.Run(ctx)
		close(replies)
		require.Len(t, replies, 2, "buffered command stalled during polling backoff")
		require.Equal(t, "help", <-replies)
		require.Equal(t, "list", <-replies)
		require.Equal(t, 2, polls, "getUpdates must respect retry_after")
	})
}

func TestTelegramRunsBufferedCommandDuringPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		pollStarted, pollStopped := make(chan struct{}), make(chan struct{})
		replies := make(chan string, 2)
		polls := 0
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			body := `{"ok":true}`
			switch req.URL.Path {
			case "/bottoken/getUpdates":
				polls++
				if polls == 1 {
					body = `{"ok":true,"result":[
						{"update_id":8,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"help"}},
						{"update_id":9,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"list"}}
					]}`
					break
				}
				close(pollStarted)
				<-req.Context().Done()
				close(pollStopped)
				return nil, req.Context().Err()
			case "/bottoken/sendMessage":
				select {
				case <-pollStarted:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
				reply := req.FormValue("text")
				replies <- reply
				if reply == "list" {
					cancel()
				}
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		bot := telegram.New(handler(func(_ context.Context, req command.Request) command.Response {
			return command.Response{Parts: []string{req.Text}}
		}), telegram.Options{Token: "token", Client: client, CommandTimeout: 3 * time.Second})
		bot.Run(ctx)
		require.Len(t, replies, 2, "buffered command stalled during getUpdates")
		require.Equal(t, "help", <-replies)
		require.Equal(t, "list", <-replies)
		select {
		case <-pollStopped:
		default:
			t.Fatal("getUpdates was still running after shutdown")
		}
	})
}

type retryPollAPI struct {
	cancel                                          context.CancelFunc
	firstAttempted, firstDelivered, secondDelivered atomic.Bool
	premature, acknowledged                         bool
	polls                                           int
}

func (a *retryPollAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	code, body := http.StatusOK, `{"ok":true}`
	switch req.URL.Path {
	case "/bottoken/getUpdates":
		body = a.updates(req.FormValue("offset"))
	case "/bottoken/sendMessage":
		code, body = a.send(req.FormValue("chat_id"))
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (a *retryPollAPI) updates(offset string) string {
	const empty = `{"ok":true,"result":[]}`
	const first = `{"update_id":8,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"load standup.ogg"}}`
	const second = `{"update_id":9,"message":{"from":{"id":123},"chat":{"type":"private"},"text":"status 42"}}`
	a.polls++
	if a.polls > 20 {
		a.cancel()
		return empty
	}
	switch offset {
	case "0":
		updates := first
		if a.firstAttempted.Load() {
			updates += "," + second
		}
		return `{"ok":true,"result":[` + updates + `]}`
	case "9":
		a.premature = a.premature || !a.firstDelivered.Load()
		return `{"ok":true,"result":[` + second + `]}`
	default:
		a.acknowledged = offset == "10" && a.firstDelivered.Load() && a.secondDelivered.Load()
		a.premature = a.premature || !a.acknowledged
		a.cancel()
		return empty
	}
}

func (a *retryPollAPI) send(recipient string) (int, string) {
	if recipient != "321" {
		a.secondDelivered.Store(true)
		return http.StatusOK, `{"ok":true}`
	}
	a.firstAttempted.Store(true)
	if !a.secondDelivered.Load() {
		return http.StatusTooManyRequests, `{"ok":false,"error_code":429,"parameters":{"retry_after":3}}`
	}
	a.firstDelivered.Store(true)
	return http.StatusOK, `{"ok":true}`
}

func TestTelegramWaitsForRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var mu sync.Mutex
		var sent []time.Time
		var acknowledged, premature bool
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			code := http.StatusOK
			body := `{"ok":true}`
			switch req.URL.Path {
			case "/bottoken/getUpdates":
				if req.FormValue("offset") == "9" {
					acknowledged = true
					premature = len(sent) < 2
					body = `{"ok":true,"result":[]}`
					cancel()
				} else {
					body = `{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"help"}}]}`
				}
			case "/bottoken/sendMessage":
				sent = append(sent, time.Now())
				if len(sent) == 1 {
					code = http.StatusTooManyRequests
					body = `{"ok":false,"error_code":429,"parameters":{"retry_after":3}}`
				}
			}
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			return command.Response{Parts: []string{"Ответ"}}
		}), telegram.Options{Token: "token", Client: client, CommandTimeout: time.Second})
		bot.Run(ctx)
		require.True(t, acknowledged)
		require.False(t, premature)
		require.Len(t, sent, 2)
		require.Equal(t, 3*time.Second, sent[1].Sub(sent[0]))
	})
}

type downloadTransport struct {
	closed atomic.Bool
}

type downloadBody struct {
	io.Reader

	closed *atomic.Bool
}

func (b downloadBody) Close() error {
	b.closed.Store(true)
	return nil
}

func (d *downloadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/file/bottoken/recording.ogg" {
		return nil, fmt.Errorf("unexpected download path: %s", req.URL.Path)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: downloadBody{strings.NewReader("sample"), &d.closed}}, nil
}

func TestTelegramAttachmentsAndReplies(t *testing.T) {
	for _, kind := range []string{"voice", "audio", "document"} {
		t.Run(kind, func(t *testing.T) {
			api := make(chan string, 4)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/bottoken/getFile":
					api <- r.FormValue("file_id")
					_, _ = io.WriteString(w, `{"ok":true,"result":{"file_path":"recording.ogg"}}`)
				case "/bottoken/sendMessage":
					api <- r.FormValue("chat_id") + ":" + r.FormValue("text")
					_, _ = io.WriteString(w, `{"ok":true}`)
				case "/bottoken/sendDocument":
					file, header, err := r.FormFile("document")
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					defer file.Close()
					body, err := io.ReadAll(file)
					if err != nil {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					api <- r.FormValue("chat_id") + ":" + header.Filename + ":" + string(body)
					_, _ = io.WriteString(w, `{"ok":true}`)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			download := &downloadTransport{}
			h := handler(func(ctx context.Context, req command.Request) command.Response {
				require.Equal(t, domain.PlatformTelegram, req.Platform)
				require.Equal(t, "321", req.ExternalID)
				require.Equal(t, "987", req.SourceEventID)
				require.Equal(t, "recording.ogg", req.Attachment.Name)
				require.Equal(t, "ogg", req.Attachment.Format)
				require.Equal(t, "audio/ogg", req.Attachment.MIME)
				require.EqualValues(t, 6, req.Attachment.Size)
				require.NotNil(t, ctx.Done())
				stream, err := req.Attachment.Open(ctx)
				require.NoError(t, err)
				body, err := io.ReadAll(stream)
				require.NoError(t, err)
				require.NoError(t, stream.Close())
				require.Equal(t, "sample", string(body))
				return command.Response{
					Parts: []string{"первая", "вторая"},
					File:  &command.File{Name: "meeting-1.txt", Text: "транскрипция"},
				}
			})
			bot := telegram.New(h, telegram.Options{
				Token:          "token",
				BaseURL:        srv.URL,
				Client:         srv.Client(),
				Downloads:      &http.Client{Transport: download},
				CommandTimeout: time.Second,
			})
			raw := fmt.Sprintf(`{"update_id":987,"message":{"from":{"id":321},"chat":{"type":"private"},"%s":
    {"file_id":"attachment","file_name":"recording.ogg","mime_type":"audio/ogg","file_size":6}}}`, kind)
			var update telegram.Update
			require.NoError(t, json.Unmarshal([]byte(raw), &update))
			require.NoError(t, bot.HandleUpdate(t.Context(), update))
			require.Equal(t, "attachment", <-api)
			require.Equal(t, "321:первая", <-api)
			require.Equal(t, "321:вторая", <-api)
			require.Equal(t, "321:meeting-1.txt:транскрипция", <-api)
			require.True(t, download.closed.Load())
		})
	}
}

func TestTelegramPollingCancellationAndPrivateErrors(t *testing.T) {
	started, processed := make(chan struct{}), make(chan string, 3)
	var attempts, commands atomic.Int32
	base := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/botsecret/getUpdates":
			if r.FormValue("offset") == "0" {
				_, _ = io.WriteString(
					w,
					`{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},"chat":{"type":"private"},"text":"/start"}}]}`,
				)
				return
			}
			close(started)
			<-r.Context().Done()
		case "/botsecret/sendMessage":
			processed <- r.FormValue("chat_id") + ":" + r.FormValue("text")
			if attempts.Add(1) == 2 {
				_, _ = io.WriteString(w, `{"ok":true}`)
				return
			}
			http.Error(w, "secret /file/botsecret/path transcript", http.StatusBadGateway)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer base.Close()
	bot := telegram.New(handler(func(_ context.Context, _ command.Request) command.Response {
		commands.Add(1)
		return command.Response{Parts: []string{"Встреча #42 принята\nСтатус: created"}}
	}), telegram.Options{Token: "secret", BaseURL: base.URL, Client: base.Client(), CommandTimeout: time.Second})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); bot.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("polling did not advance")
	}
	require.EqualValues(t, 2, attempts.Load(), "offset advanced before the reply succeeded")
	require.EqualValues(t, 1, commands.Load(), "retry must not re-run the command")
	for range 2 {
		require.Equal(t, "321:Встреча #42 принята\nСтатус: created", <-processed)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("polling did not stop")
	}
	err := bot.HandleUpdate(t.Context(), telegram.Update{ID: 99, Message: func() *telegram.Message {
		msg := &telegram.Message{Text: "/start"}
		msg.From.ID = 321
		msg.Chat.Type = "private"
		return msg
	}()})
	require.ErrorContains(t, err, "502")
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), "transcript")
}

func TestTelegramSendNotification(t *testing.T) {
	t.Run("parts delivered in order", func(t *testing.T) {
		api := make(chan string, 3)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/bottoken/sendMessage" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			api <- r.FormValue("chat_id") + ":" + r.FormValue("text")
			_, _ = io.WriteString(w, `{"ok":true}`)
		}))
		defer srv.Close()
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			t.Fatal("Send must not run the command handler")
			return command.Response{}
		}), telegram.Options{Token: "token", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second})

		require.NoError(t, bot.Send(t.Context(), "321", command.Response{Parts: []string{"первая", "вторая"}}))
		require.Equal(t, "321:первая", <-api)
		require.Equal(t, "321:вторая", <-api)
	})

	t.Run("platform error is not retried and token stays out of logs", func(t *testing.T) {
		var calls atomic.Int32
		var buf bytes.Buffer
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			http.Error(w, "secret detail", http.StatusInternalServerError)
		}))
		defer srv.Close()
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			t.Fatal("Send must not run the command handler")
			return command.Response{}
		}), telegram.Options{
			Token: "secret", BaseURL: srv.URL, Client: srv.Client(), CommandTimeout: time.Second,
			Logger: slog.New(slog.NewJSONHandler(&buf, nil)),
		})

		err := bot.Send(t.Context(), "321", command.Response{Parts: []string{"текст уведомления"}})
		require.Error(t, err)
		require.EqualValues(t, 1, calls.Load(), "notification delivery must not retry")
		require.NotContains(t, err.Error(), "secret")
		require.NotContains(t, buf.String(), "secret")
		require.NotContains(t, buf.String(), "текст уведомления")
	})
}
