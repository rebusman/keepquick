// Package notifier доставляет уведомления о статусе встречи на платформу пользователя.
package notifier

import (
	"context"
	"log/slog"

	"keepquick/internal/adapter/command"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// Sender отправляет готовый ответ внешнему идентификатору пользователя одной платформы.
type Sender interface {
	Send(ctx context.Context, externalID string, r command.Response) error
}

// Notifier выбирает отправителя по платформе пользователя и строит текст из единого каталога
// command.
type Notifier struct {
	senders map[domain.Platform]Sender
	logger  *slog.Logger
}

// New собирает notifier без отправителей: до регистрации уведомления пропускаются.
func New(logger *slog.Logger) *Notifier {
	return &Notifier{senders: make(map[domain.Platform]Sender), logger: logger}
}

// Register подключает отправителя платформы.
func (n *Notifier) Register(platform domain.Platform, sender Sender) {
	n.senders[platform] = sender
}

// Notify доставляет событие пользователю; сбой доставки не возвращается вызывающему.
func (n *Notifier) Notify(ctx context.Context, to domain.User, event usecase.NotifyEvent) {
	response, ok := n.response(event)
	if !ok {
		n.logSkip(ctx, to, event, "unknown_event")
		return
	}
	sender, ok := n.senders[to.Platform]
	if !ok {
		n.logSkip(ctx, to, event, "sender_missing")
		return
	}
	if n.logger != nil {
		n.logger.DebugContext(ctx, "[FIX:R2] notification delivery",
			"component", "notifier", "meeting_id", event.MeetingID,
			"platform", string(to.Platform), "event", string(event.Kind))
	}
	if err := sender.Send(ctx, to.ExternalID, response); err != nil {
		if n.logger != nil {
			n.logger.WarnContext(ctx, "notification send failed", "fix", "[FIX:R2]",
				"component", "notifier", "user_id", to.ID, "meeting_id", event.MeetingID,
				"platform", string(to.Platform), "event", string(event.Kind),
				"error_code", "notify_send_failed")
		}
		return
	}
	if n.logger != nil {
		n.logger.InfoContext(ctx, "notification sent", "fix", "[FIX:R2]",
			"component", "notifier", "user_id", to.ID, "meeting_id", event.MeetingID,
			"platform", string(to.Platform), "event", string(event.Kind))
	}
}

func (n *Notifier) response(event usecase.NotifyEvent) (command.Response, bool) {
	switch event.Kind {
	case usecase.NotifyStarted:
		return command.StartedMessage(event.MeetingID), true
	case usecase.NotifyCompleted:
		return command.CompletedMessage(event.MeetingID, event.Summary, 0), true
	case usecase.NotifyFailed:
		return command.FailedMessage(event.MeetingID, event.Reason, 0), true
	default:
		return command.Response{}, false
	}
}

func (n *Notifier) logSkip(ctx context.Context, to domain.User, event usecase.NotifyEvent, code string) {
	if n.logger != nil {
		n.logger.WarnContext(ctx, "notification skipped",
			"component", "notifier", "user_id", to.ID, "meeting_id", event.MeetingID,
			"platform", string(to.Platform), "event", string(event.Kind), "error_code", code)
	}
}

var _ usecase.Notifier = (*Notifier)(nil)
