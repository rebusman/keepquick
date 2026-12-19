package config

import "log/slog"

// Secret — строка, скрывающая учётные данные при форматировании и сериализации.
type Secret string

// Value возвращает учётные данные для клиента.
func (s Secret) Value() string { return string(s) }

// String возвращает маску.
func (s Secret) String() string { return "***" }

// GoString возвращает маску для форматирования Go-синтаксиса.
func (s Secret) GoString() string { return s.String() }

// LogValue предотвращает случайное раскрытие через slog.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.String()) }

// MarshalText скрывает значение при текстовой и JSON-сериализации.
func (s Secret) MarshalText() ([]byte, error) { return []byte(s.String()), nil }
