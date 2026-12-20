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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/transport"
	"keepquick/internal/adapter/transport/telegram"
	"keepquick/internal/domain"
)

type handler func(context.Context, command.Request) command.Response

func (h handler) Handle(ctx context.Context, req command.Request) command.Response {
	return h(ctx, req)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestTelegramAudioFormat(t *testing.T) {
	for _, tc := range []struct{ mime, format, head string }{
		{"audio/opus", "ogg", "OggS12345678"},
		{"audio/x-wav", "wav", "RIFF1234WAVE"},
		{"audio/ogg; codecs=opus", "ogg", "OggS12345678"},
		{"application/octet-stream", "mp3", "ID3 recording"},
		{"", "mp3", "ID3 recording"},
		{"text/plain", "mp3", "arbitrary text"},
	} {
		t.Run(tc.mime, func(t *testing.T) {
			var attachment *command.Attachment
			bot := telegram.New(handler(func(_ context.Context, req command.Request) command.Response {
				attachment = req.Attachment
				return command.Response{}
			}), telegram.Options{CommandTimeout: time.Second})
			msg := &telegram.Message{Audio: &telegram.Attachment{Name: "record.mp3", MIME: tc.mime}}
			msg.From.ID, msg.Chat.Type = 1, "private"
			require.NoError(t, bot.HandleUpdate(t.Context(), telegram.Update{ID: 1, Message: msg}))
			require.NotNil(t, attachment)
			require.Equal(t, tc.format, attachment.Format)
			err := domain.ValidateContent(attachment.Format, []byte(tc.head))
			if tc.mime == "text/plain" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func updatesResponse(items ...string) *http.Response {
	body := `{"ok":true,"result":[` + strings.Join(items, ",") + `]}`
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}
}

func TestTelegramShrinksBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		const item = `{"update_id":%d,"message":{"from":{"id":7},"chat":{"type":"private"},"text":"%s"}}`
		payload := strings.Repeat("x", 2400)
		first, second := fmt.Sprintf(item, 7, payload), fmt.Sprintf(item, 12, payload)
		var acknowledged bool
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.FormValue("offset") {
			case "0":
				if req.FormValue("limit") == "1" {
					return updatesResponse(first), nil
				}
				return updatesResponse(first, second), nil
			case "8":
				return updatesResponse(second), nil
			case "13":
				acknowledged = true
			default:
				t.Error("unexpected offset", req.FormValue("offset"))
			}
			cancel()
			return updatesResponse(), nil
		})}
		var ids []string
		bot := telegram.New(handler(func(_ context.Context, req command.Request) command.Response {
			ids = append(ids, req.SourceEventID)
			return command.Response{}
		}), telegram.Options{Client: client, CommandTimeout: time.Second, MaxResponseBytes: 4096})
		bot.Run(ctx)
		require.Equal(t, []string{"7", "12"}, ids)
		require.True(t, acknowledged)
	})
}

type reducedBatchAPI struct {
	cancel                                          context.CancelFunc
	firstAttempted, firstDelivered, secondDelivered atomic.Bool
	premature                                       bool
}

func (a *reducedBatchAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	code, body := http.StatusOK, `{"ok":true}`
	switch req.URL.Path {
	case "/bottoken/getUpdates":
		body = a.updates(req.FormValue("offset"), req.FormValue("limit"))
	case "/bottoken/sendMessage":
		code, body = a.send(req.FormValue("chat_id"))
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (a *reducedBatchAPI) updates(offset, limit string) string {
	const (
		prefix = `{"update_id":%d,"message":{"from":{"id":%d},"chat":{"type":"private"},"text":"%s"}}`
	)
	all := []struct {
		id, sender int
		text       string
	}{{8, 321, "load"}, {9, 123, "status"}, {10, 555, strings.Repeat("x", 1000)}}
	from, _ := strconv.Atoi(offset)
	size, _ := strconv.Atoi(limit)
	if from > 8 {
		a.premature = a.premature || !a.firstDelivered.Load()
	}
	if from > 9 {
		a.cancel()
	}
	var items []string
	for _, u := range all {
		if u.id >= from && len(items) < size {
			items = append(items, fmt.Sprintf(prefix, u.id, u.sender, u.text))
		}
	}
	return `{"ok":true,"result":[` + strings.Join(items, ",") + `]}`
}

func (a *reducedBatchAPI) send(recipient string) (int, string) {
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

func TestTelegramReducedBatchPollsPastPendingReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		api := &reducedBatchAPI{cancel: cancel}
		var commands atomic.Int32
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			commands.Add(1)
			return command.Response{Parts: []string{"Ответ"}}
		}), telegram.Options{
			Token: "token", Client: &http.Client{Transport: api}, CommandTimeout: time.Second, MaxResponseBytes: 600,
		})
		bot.Run(ctx)
		require.True(t, api.secondDelivered.Load(), "another user's command stalled behind a reduced batch")
		require.True(t, api.firstDelivered.Load())
		require.False(t, api.premature, "offset advanced past an undelivered reply")
		require.EqualValues(t, 2, commands.Load())
	})
}

func TestTelegramDoesNotResendOversizedConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		var sends atomic.Int32
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			body := `{"ok":true,"result":[]}`
			switch req.URL.Path {
			case "/bottoken/getUpdates":
				if req.FormValue("offset") == "9" {
					cancel()
				} else {
					body = `{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},` +
						`"chat":{"type":"private"},"text":"help"}}]}`
				}
			case "/bottoken/sendMessage":
				sends.Add(1)
				body = `{"ok":true,"result":{"text":"` + strings.Repeat("x", 400) + `"}}`
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		var logs bytes.Buffer
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			return command.Response{Parts: []string{"Секретный ответ"}}
		}), telegram.Options{
			Token: "token", Client: client, CommandTimeout: time.Second, MaxResponseBytes: 300,
			Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		})
		bot.Run(ctx)
		require.EqualValues(t, 1, sends.Load(), "accepted message was sent again")
		require.Contains(t, logs.String(), "confirmation exceeds response limit")
		require.NotContains(t, logs.String(), "[FIX")
		require.NotContains(t, logs.String(), "Секретный")
	})
}

func TestTelegramSendsRemainingPartsAfterOversizedConfirmation(t *testing.T) {
	response := command.Response{
		Parts: []string{"one", "two"},
		File:  &command.File{Name: "notes.txt", Text: "document"},
	}
	newBot := func(h transport.Handler, sent *[]string, mu *sync.Mutex) *telegram.Bot {
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			body := `{"ok":true,"result":[]}`
			switch req.URL.Path {
			case "/bottoken/sendMessage":
				mu.Lock()
				*sent = append(*sent, req.FormValue("text"))
				mu.Unlock()
				body = `{"ok":true,"result":{"text":"` + strings.Repeat("x", 400) + `"}}`
			case "/bottoken/sendDocument":
				mu.Lock()
				*sent = append(*sent, "document")
				mu.Unlock()
				body = `{"ok":true}`
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		return telegram.New(h, telegram.Options{
			Token: "token", Client: client, CommandTimeout: time.Second, MaxResponseBytes: 300,
		})
	}

	t.Run("send", func(t *testing.T) {
		var mu sync.Mutex
		var sent []string
		err := newBot(nil, &sent, &mu).Send(t.Context(), "321", response)
		require.ErrorIs(t, err, transport.ErrResponseTooLarge, "overflow stays visible to the caller")
		require.Equal(t, []string{"one", "two", "document"}, sent)
	})

	t.Run("run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var mu sync.Mutex
			var sent []string
			var stopped atomic.Bool
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body := `{"ok":true,"result":[]}`
				switch req.URL.Path {
				case "/bottoken/getUpdates":
					if req.FormValue("offset") == "9" {
						if stopped.CompareAndSwap(false, true) {
							cancel()
						}
					} else {
						body = `{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},` +
							`"chat":{"type":"private"},"text":"help"}}]}`
					}
				case "/bottoken/sendMessage":
					mu.Lock()
					sent = append(sent, req.FormValue("text"))
					mu.Unlock()
					body = `{"ok":true,"result":{"text":"` + strings.Repeat("x", 400) + `"}}`
				case "/bottoken/sendDocument":
					mu.Lock()
					sent = append(sent, "document")
					mu.Unlock()
					body = `{"ok":true}`
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			var commands atomic.Int32
			bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
				commands.Add(1)
				return response
			}), telegram.Options{Token: "token", Client: client, CommandTimeout: time.Second, MaxResponseBytes: 300})
			bot.Run(ctx)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{"one", "two", "document"}, sent, "each accepted message is sent exactly once")
			require.EqualValues(t, 1, commands.Load())
		})
	})
}

type quietWindowAPI struct {
	mu            sync.Mutex
	cancel        context.CancelFunc
	firstAttempts int
}

func (a *quietWindowAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	code, body := http.StatusOK, `{"ok":true}`
	switch req.URL.Path {
	case "/bottoken/getUpdates":
		body = a.updates(req.FormValue("offset"), req.FormValue("limit"))
	case "/bottoken/sendMessage":
		if req.FormValue("chat_id") == "321" {
			a.firstAttempts++
			if a.firstAttempts == 1 {
				code, body = http.StatusTooManyRequests, `{"ok":false,"error_code":429,"parameters":{"retry_after":4}}`
			}
		}
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (a *quietWindowAPI) updates(offset, limit string) string {
	const format = `{"update_id":%d,"message":{"from":{"id":%d},"chat":{"type":"private"},"text":"%s"}}`
	all := []struct {
		id, sender int
		text       string
	}{{8, 321, "first"}, {9, 123, strings.Repeat("x", 250)}}
	from, _ := strconv.Atoi(offset)
	size, _ := strconv.Atoi(limit)
	if from > 9 {
		a.cancel()
	}
	var items []string
	for _, u := range all {
		if u.id >= from && len(items) < size {
			items = append(items, fmt.Sprintf(format, u.id, u.sender, u.text))
		}
	}
	return `{"ok":true,"result":[` + strings.Join(items, ",") + `]}`
}

func TestTelegramWaitsQuietlyForPendingReplyWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		var logs bytes.Buffer
		var commands atomic.Int32
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			commands.Add(1)
			return command.Response{Parts: []string{"ok"}}
		}), telegram.Options{
			Token: "token", Client: &http.Client{Transport: &quietWindowAPI{cancel: cancel}},
			CommandTimeout: time.Second, MaxResponseBytes: 400,
			Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		})
		bot.Run(ctx)
		require.EqualValues(t, 2, commands.Load(), "both commands run once after the window opens")
		require.Contains(t, logs.String(), "batch_too_large", "the wait itself stays diagnosable")
		for line := range strings.SplitSeq(logs.String(), "\n") {
			if strings.Contains(line, "batch_too_large") {
				require.NotContains(t, line, "level=WARN", "waiting for a pending reply is expected, not a warning")
			}
		}
		require.NotContains(t, logs.String(), "[FIX")
	})
}

func TestTelegramRetriesOversizedErrorBody(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
				defer cancel()
				var sends atomic.Int32
				client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					code, body := http.StatusOK, `{"ok":true,"result":[]}`
					switch req.URL.Path {
					case "/bottoken/getUpdates":
						if req.FormValue("offset") == "9" {
							cancel()
						} else {
							body = `{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},` +
								`"chat":{"type":"private"},"text":"help"}}]}`
						}
					case "/bottoken/sendMessage":
						sends.Add(1)
						code = status
						body = fmt.Sprintf(
							`{"ok":false,"error_code":%d,"description":"%s"}`, status, strings.Repeat("x", 400),
						)
					}
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				var commands atomic.Int32
				bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
					commands.Add(1)
					return command.Response{Parts: []string{"Ответ"}}
				}), telegram.Options{Token: "token", Client: client, CommandTimeout: time.Second, MaxResponseBytes: 300})
				bot.Run(ctx)
				require.EqualValues(t, 5, sends.Load(), "transient status must keep its retries")
				require.EqualValues(t, 1, commands.Load(), "delivery failure must not re-run the command")
			})
		})
	}
}

type senderOrderAPI struct {
	mu                      sync.Mutex
	cancel                  context.CancelFunc
	otherDelivered          bool
	firstDelivered          bool
	delivered               []string
	premature, acknowledged bool
}

func (a *senderOrderAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	code, body := http.StatusOK, `{"ok":true}`
	switch req.URL.Path {
	case "/bottoken/getUpdates":
		body = a.updates(req.FormValue("offset"), req.FormValue("limit"))
	case "/bottoken/sendMessage":
		code, body = a.send(req.FormValue("chat_id"), req.FormValue("text"))
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (a *senderOrderAPI) updates(offset, limit string) string {
	const format = `{"update_id":%d,"message":{"from":{"id":%d},"chat":{"type":"private"},"text":"%s"}}`
	all := []struct {
		id, sender int
		text       string
	}{{8, 321, "first"}, {9, 321, "second"}, {10, 123, "other"}}
	from, _ := strconv.Atoi(offset)
	size, _ := strconv.Atoi(limit)
	if from > 8 && !a.firstDelivered {
		a.premature = true
	}
	if from > 10 {
		a.acknowledged = len(a.delivered) == 3
		a.cancel()
	}
	var items []string
	for _, u := range all {
		if u.id >= from && len(items) < size {
			items = append(items, fmt.Sprintf(format, u.id, u.sender, u.text))
		}
	}
	return `{"ok":true,"result":[` + strings.Join(items, ",") + `]}`
}

func (a *senderOrderAPI) send(recipient, text string) (int, string) {
	if recipient == "321" && text == "first" && !a.firstDelivered {
		if !a.otherDelivered {
			return http.StatusTooManyRequests, `{"ok":false,"error_code":429,"parameters":{"retry_after":3}}`
		}
		a.firstDelivered = true
	}
	if recipient != "321" {
		a.otherDelivered = true
	}
	a.delivered = append(a.delivered, text)
	return http.StatusOK, `{"ok":true}`
}

func TestTelegramKeepsSenderOrderDuringRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		api := &senderOrderAPI{cancel: cancel}
		var mu sync.Mutex
		var executed []string
		bot := telegram.New(handler(func(_ context.Context, req command.Request) command.Response {
			mu.Lock()
			executed = append(executed, req.Text)
			mu.Unlock()
			return command.Response{Parts: []string{req.Text}}
		}), telegram.Options{Token: "token", Client: &http.Client{Transport: api}, CommandTimeout: time.Second})
		bot.Run(ctx)

		api.mu.Lock()
		defer api.mu.Unlock()
		mu.Lock()
		defer mu.Unlock()
		require.ElementsMatch(t, []string{"first", "second", "other"}, executed, "each command runs exactly once")
		require.Less(t, slices.Index(executed, "first"), slices.Index(executed, "second"))
		require.Less(t, slices.Index(api.delivered, "other"), slices.Index(api.delivered, "first"),
			"another user's reply waited for a rate-limited sender")
		require.Less(t, slices.Index(api.delivered, "first"), slices.Index(api.delivered, "second"))
		require.False(t, api.premature, "offset advanced past an undelivered reply")
		require.True(t, api.acknowledged, "all updates must be acknowledged after delivery")
	})
}

func TestTelegramOversizedUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var log bytes.Buffer
		var attempts []time.Time
		var polls int
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			polls++
			if req.FormValue("offset") != "0" || polls > 20 {
				t.Error("oversized update acknowledged or polling without backoff")
				cancel()
			}
			if req.FormValue("limit") == "1" {
				attempts = append(attempts, time.Now())
				if len(attempts) == 2 {
					cancel()
				}
			}
			return updatesResponse(`{"update_id":5,"message":{"text":"` + strings.Repeat("secret", 100) + `"}}`), nil
		})}
		bot := telegram.New(nil, telegram.Options{
			Client: client, MaxResponseBytes: 256, Logger: slog.New(slog.NewTextHandler(&log, nil)),
		})
		bot.Run(ctx)
		require.Len(t, attempts, 2)
		require.GreaterOrEqual(t, attempts[1].Sub(attempts[0]), time.Second)
		require.Contains(t, log.String(), "update_too_large")
		require.NotContains(t, log.String(), "secret")
	})
}

func TestTelegramRecoversBatchDuringContinuousStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		const item = `{"update_id":%d,"message":{"from":{"id":%d},"chat":{"type":"private"},"text":"help"}}`
		var mu sync.Mutex
		var limits []int
		var nextID int64
		var shrinkPhase atomic.Bool
		shrinkPhase.Store(true)
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			limit, _ := strconv.Atoi(req.FormValue("limit"))
			mu.Lock()
			limits = append(limits, limit)
			mu.Unlock()
			if shrinkPhase.Load() && limit > 1 {
				return updatesResponse(
					`{"update_id":9,"message":{"text":"` + strings.Repeat("x", 2000) + `"}}`), nil
			}
			shrinkPhase.Store(false)
			if limit >= 4 {
				cancel()
				return updatesResponse(), nil
			}
			var items []string
			for range limit {
				items = append(items, fmt.Sprintf(item, nextID+1, nextID+1))
				nextID++
			}
			return updatesResponse(items...), nil
		})}
		var commands atomic.Int32
		bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
			commands.Add(1)
			return command.Response{}
		}), telegram.Options{
			Token: "token", Client: client, CommandTimeout: time.Second, MaxResponseBytes: 600,
		})
		bot.Run(ctx)
		mu.Lock()
		defer mu.Unlock()
		lastOne := slices.Index(limits, 1)
		require.NotEqual(t, -1, lastOne, "batch must shrink down to one update")
		tail := limits[lastOne:]
		require.Contains(t, tail, 2, "full batches must grow the limit from one update")
		require.GreaterOrEqual(t, slices.Max(tail), 4,
			"full batches must recover the batch size without a pause in the stream")
		require.EqualValues(t, commands.Load(), nextID, "each served update must be processed exactly once")
	})
}

func TestTelegramResumesAfterLimitIncrease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const item = `{"update_id":42,"message":{"from":{"id":7},"chat":{"type":"private"},"text":"help"}}`
		var acknowledged bool
		client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.FormValue("offset") {
			case "0":
				if !acknowledged {
					return updatesResponse(item), nil
				}
			case "43":
				acknowledged = true
			default:
				t.Error("unexpected offset", req.FormValue("offset"))
			}
			<-req.Context().Done()
			return nil, req.Context().Err()
		})}
		var ids []string
		h := handler(func(_ context.Context, req command.Request) command.Response {
			ids = append(ids, req.SourceEventID)
			return command.Response{}
		})
		run := func(limit int64) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			telegram.New(h, telegram.Options{
				Client: client, MaxResponseBytes: limit, CommandTimeout: time.Second,
			}).Run(ctx)
		}
		run(64)
		require.Empty(t, ids)
		require.False(t, acknowledged)
		run(1024)
		require.Equal(t, []string{"42"}, ids)
		require.True(t, acknowledged)
	})
}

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

type deliveryCase struct {
	name      string
	code      int
	body      string
	wantSends int
	wantSpan  time.Duration
}

func TestTelegramBoundsDeliveryRetries(t *testing.T) {
	for _, test := range []deliveryCase{
		{"multipart", http.StatusServiceUnavailable, `{"ok":false,"error_code":503}`, 5, 7 * time.Second},
		{"attempt limit", http.StatusServiceUnavailable, `{"ok":false,"error_code":503}`, 5, 15 * time.Second},
		{"deadline", http.StatusTooManyRequests,
			`{"ok":false,"error_code":429,"parameters":{"retry_after":50}}`, 3, 100 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkDelivery(t, test) })
		})
	}
}

func checkDelivery(t *testing.T, test deliveryCase) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	var mu sync.Mutex
	var sent []time.Time
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		body := `{"ok":true,"result":[]}`
		code := http.StatusOK
		switch req.URL.Path {
		case "/bottoken/getUpdates":
			if req.FormValue("offset") != "9" {
				body = `{"ok":true,"result":[{"update_id":8,"message":{"from":{"id":321},` +
					`"chat":{"type":"private"},"text":"help"}}]}`
			} else {
				cancel()
			}
		case "/bottoken/sendMessage":
			sent = append(sent, time.Now())
			code, body = test.code, test.body
			if test.name == "multipart" && len(sent) == 1 {
				code, body = http.StatusOK, `{"ok":true}`
			}
		}
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	var commands atomic.Int32
	bot := telegram.New(handler(func(context.Context, command.Request) command.Response {
		commands.Add(1)
		if test.name == "multipart" {
			return command.Response{Parts: []string{"one", "two"}}
		}
		return command.Response{Parts: []string{"Ответ"}}
	}), telegram.Options{Token: "token", Client: client, CommandTimeout: time.Second})
	bot.Run(ctx)
	require.Len(t, sent, test.wantSends)
	require.Equal(t, test.wantSpan, sent[len(sent)-1].Sub(sent[0]))
	require.EqualValues(t, 1, commands.Load(), "delivery failure must not re-run the command")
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

func TestDownloadWithinBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		msg := &telegram.Message{Voice: &telegram.Attachment{ID: "voice"}}
		msg.From.ID = 1
		msg.Chat.Type = "private"
		api := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"ok":true,"result":{"file_path":"voice.ogg"}}`)),
			}, nil
		})}
		download := &http.Client{
			Timeout: time.Minute,
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				select {
				case <-r.Context().Done():
					return nil, r.Context().Err()
				case <-time.After(40 * time.Second):
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("OggS"))}, nil
				}
			}),
		}
		var opened bool
		bot := telegram.New(handler(func(ctx context.Context, req command.Request) command.Response {
			stream, err := req.Attachment.Open(ctx)
			require.NoError(t, err)
			require.NoError(t, stream.Close())
			opened = true
			return command.Response{}
		}), telegram.Options{Client: api, Downloads: download, CommandTimeout: 100 * time.Second, SendTimeout: 10 * time.Second})
		require.NoError(t, bot.HandleUpdate(t.Context(), telegram.Update{ID: 1, Message: msg}))
		require.True(t, opened)
	})
}

func TestPlatformResponseLimit(t *testing.T) {
	const body = `{"ok":true}  `
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	for _, delta := range []int64{0, 1} {
		bot := telegram.New(
			nil,
			telegram.Options{Client: client, SendTimeout: time.Second, MaxResponseBytes: int64(len(body)) - delta},
		)
		err := bot.Send(t.Context(), "1", command.Response{Parts: []string{"test"}})
		require.Equal(t, delta == 0, err == nil)
	}
}
