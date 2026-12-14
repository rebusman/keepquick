package notifier_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/notifier"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type fakeSender struct {
	calls    int
	external string
	response command.Response
	err      error
}

func (f *fakeSender) Send(_ context.Context, externalID string, r command.Response) error {
	f.calls++
	f.external = externalID
	f.response = r
	return f.err
}

func testLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func TestNotifierDispatch(t *testing.T) {
	t.Run("platform selection", func(t *testing.T) {
		tg, vk := &fakeSender{}, &fakeSender{}
		n := notifier.New(nil)
		n.Register(domain.PlatformTelegram, tg)
		n.Register(domain.PlatformVK, vk)

		n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformVK, ExternalID: "vk-1"},
			usecase.NotifyEvent{Kind: usecase.NotifyStarted, MeetingID: 7})
		require.Zero(t, tg.calls)
		require.Equal(t, 1, vk.calls)
		require.Equal(t, "vk-1", vk.external)
		require.Equal(t, []string{"Встреча #7 взята в обработку"}, vk.response.Parts)

		n.Notify(t.Context(), domain.User{ID: 2, Platform: domain.PlatformTelegram, ExternalID: "tg-2"},
			usecase.NotifyEvent{Kind: usecase.NotifyFailed, MeetingID: 8, Reason: "provider_unavailable"})
		require.Equal(t, 1, tg.calls)
		require.Equal(t, "tg-2", tg.external)
		require.Contains(t, tg.response.Parts[0], "Встреча #8 не обработана")
		require.Contains(t, tg.response.Parts[0], "Повторить: retry 8")
	})

	t.Run("completed carries summary", func(t *testing.T) {
		sender := &fakeSender{}
		n := notifier.New(nil)
		n.Register(domain.PlatformTelegram, sender)
		summary := domain.Summary{Title: "Итог", Text: "Выжимка встречи", Provider: "mock"}

		n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "tg-1"},
			usecase.NotifyEvent{Kind: usecase.NotifyCompleted, MeetingID: 7, Summary: summary})
		require.Equal(t, 1, sender.calls)
		require.Nil(t, sender.response.File)
		require.Contains(t, sender.response.Parts[0], "Встреча #7 обработана")
		require.Contains(t, sender.response.Parts[0], "Выжимка встречи")
	})

	t.Run("send error logged once without retry", func(t *testing.T) {
		var buf bytes.Buffer
		sender := &fakeSender{err: errors.New("platform unavailable: token=secret-token")}
		n := notifier.New(testLogger(&buf))
		n.Register(domain.PlatformTelegram, sender)

		n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "tg-1"},
			usecase.NotifyEvent{Kind: usecase.NotifyStarted, MeetingID: 7})
		require.Equal(t, 1, sender.calls, "delivery failure must not be retried")
		require.Contains(t, buf.String(), "notify_send_failed")
		require.NotContains(t, buf.String(), "secret-token")
	})

	t.Run("missing sender skips safely", func(t *testing.T) {
		var buf bytes.Buffer
		n := notifier.New(testLogger(&buf))

		n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformVK, ExternalID: "vk-1"},
			usecase.NotifyEvent{Kind: usecase.NotifyCompleted, MeetingID: 7,
				Summary: domain.Summary{Title: "T", Text: "секретная выжимка"}})
		require.Contains(t, buf.String(), "sender_missing")
		require.NotContains(t, buf.String(), "секретная выжимка")
	})

	t.Run("no senders before registration", func(t *testing.T) {
		var buf bytes.Buffer
		n := notifier.New(testLogger(&buf))
		n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "tg-1"},
			usecase.NotifyEvent{Kind: usecase.NotifyStarted, MeetingID: 7})
		require.Contains(t, buf.String(), "sender_missing")
	})
}

func TestNotifierLogSafety(t *testing.T) {
	var buf bytes.Buffer
	sender := &fakeSender{err: errors.New("Post https://api.telegram.org/bot123:SECRET/sendMessage: forbidden")}
	n := notifier.New(testLogger(&buf))
	n.Register(domain.PlatformTelegram, sender)
	summary := domain.Summary{Title: "Заголовок выжимки", Text: "Текст выжимки встречи", Provider: "mock"}

	n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "tg-1"},
		usecase.NotifyEvent{Kind: usecase.NotifyCompleted, MeetingID: 7, Summary: summary})
	n.Notify(t.Context(), domain.User{ID: 1, Platform: domain.PlatformTelegram, ExternalID: "tg-1"},
		usecase.NotifyEvent{Kind: usecase.NotifyFailed, MeetingID: 8, Reason: "provider_unavailable"})

	logs := buf.String()
	require.NotContains(t, logs, "SECRET")
	require.NotContains(t, logs, "api.telegram.org")
	require.NotContains(t, logs, "Текст выжимки встречи")
	require.NotContains(t, logs, "Заголовок выжимки")
	require.Contains(t, logs, `"meeting_id":7`)
	require.Contains(t, logs, `"platform":"telegram"`)
	require.True(t, strings.Contains(logs, "notification send failed") || strings.Contains(logs, "notify_send_failed"))
}
