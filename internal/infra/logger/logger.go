// Package logger собирает JSON-логгеры с корреляцией запросов.
package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"slices"

	"keepquick/internal/usecase"
)

// New создаёт логгер с уровнем из проверенной конфигурации.
func New(w io.Writer, level string) *slog.Logger {
	var l slog.Level
	_ = l.UnmarshalText([]byte(level))
	return slog.New(contextHandler{handler: slog.NewJSONHandler(w, &slog.HandlerOptions{Level: l})})
}

type contextHandler struct {
	handler slog.Handler
	attrs   []slog.Attr
	groups  []string
}

// Enabled сообщает, включён ли уровень для внутреннего обработчика.
func (h contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.handler.Enabled(ctx, level)
}

// Handle добавляет атрибуты корреляции и передаёт запись внутреннему обработчику.
func (h contextHandler) Handle(ctx context.Context, record slog.Record) error {
	var attrs []slog.Attr
	record.Attrs(func(attr slog.Attr) bool { attrs = append(attrs, attr); return true })
	attrs = mergeAttrs(h.attrs, scopedAttrs(attrs, h.groups))
	attrs = mergeAttrs(attrs, usecase.LogAttrs(ctx))
	output := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	output.AddAttrs(attrs...)
	return h.handler.Handle(ctx, output) //nolint:wrapcheck // Прозрачно сохраняет контракт slog.Handler.
}

// WithAttrs добавляет атрибуты к обработчику.
func (h contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	frozen := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		frozen = append(frozen, freezeAttr(attr))
	}
	h.attrs = mergeAttrs(h.attrs, scopedAttrs(frozen, h.groups))
	return h
}

// WithGroup открывает группу атрибутов.
func (h contextHandler) WithGroup(name string) slog.Handler {
	if name != "" {
		h.groups = append(append([]string(nil), h.groups...), name)
	}
	return h
}

func scopedAttrs(attrs []slog.Attr, groups []string) []slog.Attr {
	if len(attrs) == 0 {
		return nil
	}
	for _, group := range slices.Backward(groups) {
		attrs = []slog.Attr{{Key: group, Value: slog.GroupValue(attrs...)}}
	}
	return attrs
}

// mergeAttrs создаёт новое дерево с одним ключом на область, отдавая приоритет поздним значениям.
func mergeAttrs(base, incoming []slog.Attr) []slog.Attr {
	merged := append([]slog.Attr(nil), base...)
	for _, attr := range incoming {
		attr.Value = attr.Value.Resolve()
		if attr.Equal(slog.Attr{}) {
			continue
		}
		if attr.Value.Kind() == slog.KindGroup {
			children := mergeAttrs(nil, attr.Value.Group())
			if len(children) == 0 {
				continue
			}
			if attr.Key == "" {
				merged = mergeAttrs(merged, children)
				continue
			}
			attr.Value = slog.GroupValue(children...)
		}
		merged = mergeAttr(merged, attr)
	}
	return merged
}

func mergeAttr(attrs []slog.Attr, incoming slog.Attr) []slog.Attr {
	for index, previous := range attrs {
		if previous.Key != incoming.Key {
			continue
		}
		if previous.Value.Kind() == slog.KindGroup && incoming.Value.Kind() == slog.KindGroup {
			incoming.Value = slog.GroupValue(mergeAttrs(previous.Value.Group(), incoming.Value.Group())...)
		}
		attrs[index] = incoming
		return attrs
	}
	return append(attrs, incoming)
}

// freezeAttr сохраняет немедленное вычисление и неизменяемый снимок значения, как в slog.With.
func freezeAttr(attr slog.Attr) slog.Attr {
	attr.Value = attr.Value.Resolve()
	if attr.Equal(slog.Attr{}) {
		return attr
	}
	switch attr.Value.Kind() {
	case slog.KindGroup:
		children := attr.Value.Group()
		frozen := make([]slog.Attr, 0, len(children))
		for _, child := range children {
			frozen = append(frozen, freezeAttr(child))
		}
		attr.Value = slog.GroupValue(frozen...)
	case slog.KindAny:
		attr.Value = freezeAny(attr.Value.Any())
	case slog.KindString, slog.KindBool, slog.KindInt64, slog.KindUint64, slog.KindFloat64,
		slog.KindDuration, slog.KindTime, slog.KindLogValuer:
	}
	return attr
}

func freezeAny(value any) slog.Value {
	_, marshaler := value.(json.Marshaler)
	if err, ok := value.(error); ok && !marshaler {
		return slog.StringValue(err.Error())
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return slog.StringValue("!ERROR:" + err.Error())
	}
	return slog.AnyValue(json.RawMessage(bytes.TrimSpace(encoded.Bytes())))
}
