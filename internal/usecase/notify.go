package usecase

import (
	"context"
	"time"

	"keepquick/internal/domain"
)

type notifyBaseKey struct{}

// WithNotifyBase связывает доставку с жизненным циклом воркера, независимо от отмены отдельного
// шага. base отменяется при остановке приложения.
func WithNotifyBase(ctx, base context.Context) context.Context {
	return context.WithValue(ctx, notifyBaseKey{}, base)
}

// notifySender ограничивает доставку NOTIFY_TIMEOUT и остановкой приложения, сохраняя независимость
// от отмены отдельного шага.
type notifySender struct {
	notifier Notifier
	timeout  time.Duration
}

func (s notifySender) context(ctx context.Context) (context.Context, context.CancelFunc) {
	base, ok := ctx.Value(notifyBaseKey{}).(context.Context)
	if !ok {
		base = context.WithoutCancel(ctx)
	} else {
		base = WithLogAttrs(base, LogAttrs(ctx)...)
	}
	return context.WithTimeout(base, s.timeout)
}

func (s notifySender) send(ctx context.Context, to domain.User, event NotifyEvent) {
	if s.notifier == nil {
		return
	}
	nctx, cancel := s.context(ctx)
	defer cancel()
	s.notifier.Notify(nctx, to, event)
}

// WithNotifier подключает доставку уведомлений с таймаутом NOTIFY_TIMEOUT.
func WithNotifier(n Notifier, timeout time.Duration) ProcessJobOption {
	return func(p *ProcessJob) {
		p.notify = notifySender{notifier: n, timeout: timeout}
	}
}
