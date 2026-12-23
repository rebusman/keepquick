package usecase

import (
	"context"
	"log/slog"
)

type logAttrsKey struct{}

// WithLogAttrs добавляет атрибуты корреляции, не изменяя родительский контекст.
func WithLogAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	combined := append(LogAttrs(ctx), attrs...)
	return context.WithValue(ctx, logAttrsKey{}, combined)
}

// LogAttrs возвращает копию атрибутов корреляции, сохранённых в контексте.
func LogAttrs(ctx context.Context) []slog.Attr {
	attrs, _ := ctx.Value(logAttrsKey{}).([]slog.Attr)
	return append([]slog.Attr(nil), attrs...)
}
