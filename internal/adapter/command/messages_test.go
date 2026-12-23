package command_test

import (
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/domain"
)

func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

func TestNotificationMessages(t *testing.T) {
	summary := domain.Summary{
		Title: "Планёрка", Text: "Обсудили релиз.",
		KeyPoints: []string{"Дата релиза"}, Decisions: []string{"Выпустить в пятницу"},
		ActionItems: []string{"Подготовить миграцию"}, Provider: "mock",
	}

	t.Run("started", func(t *testing.T) {
		got := command.StartedMessage(7)
		require.Nil(t, got.File)
		require.Equal(t, []string{"Встреча #7 взята в обработку"}, got.Parts)
	})

	t.Run("completed with summary", func(t *testing.T) {
		got := command.CompletedMessage(7, summary, 0)
		require.Nil(t, got.File)
		require.Len(t, got.Parts, 1)
		text := got.Parts[0]
		require.Contains(t, text, "Встреча #7 обработана")
		require.Contains(t, text, "Планёрка")
		require.Contains(t, text, "Обсудили релиз.")
		require.Contains(t, text, "Ключевые пункты\n• Дата релиза")
		require.Contains(t, text, "Решения\n• Выпустить в пятницу")
		require.Contains(t, text, "Задачи\n• Подготовить миграцию")
		require.NotContains(t, text, "*")
		require.NotContains(t, text, "_")
		require.NotContains(t, text, "`")
		require.NotContains(t, text, "[")
	})

	t.Run("completed empty recording", func(t *testing.T) {
		noSpeech := domain.Summary{Title: domain.NoSpeechText, Text: domain.NoSpeechText, Provider: "system"}
		got := command.CompletedMessage(7, noSpeech, 0)
		require.Nil(t, got.File)
		require.Len(t, got.Parts, 1)
		require.Equal(t, "Встреча #7 обработана\n\nРечь не распознана", got.Parts[0])
	})

	t.Run("failed reasons match status catalog", func(t *testing.T) {
		for _, tt := range []struct {
			name   string
			reason string
			want   string
		}{
			{name: "unavailable", reason: "provider_unavailable", want: "Сервис обработки временно недоступен."},
			{name: "rate limited", reason: "provider_rate_limited", want: "Сервис обработки ограничил частоту запросов."},
			{name: "timeout", reason: "timeout", want: "Истекло время ожидания обработки."},
			{name: "recovery limit", reason: domain.RecoveryLimitExceeded,
				want: "Превышен лимит восстановлений после сбоев. Можно повторить обработку командой retry."},
			{name: "transcript too long", reason: domain.TranscriptTooLongCode, want: "Запись слишком длинная для обработки."},
			{name: "unsupported format", reason: "unsupported_format", want: "Не удалось распознать формат записи."},
			{name: "unsupported input", reason: "unsupported_input",
				want: "Сервис обработки не принял запись: неверный формат или содержимое."},
			{name: "recording missing", reason: "recording_missing", want: "Файл записи отсутствует."},
			{name: "invalid response", reason: "provider_invalid_response", want: "Сервис обработки вернул некорректный результат."},
			{name: "unknown code", reason: "provider_misconfigured", want: "Не удалось обработать запись."},
		} {
			t.Run(tt.name, func(t *testing.T) {
				got := command.FailedMessage(7, tt.reason, 0)
				require.Nil(t, got.File)
				require.Len(t, got.Parts, 1)
				require.Equal(t, "Встреча #7 не обработана: "+tt.want+" Повторить: retry 7", got.Parts[0])
				require.NotContains(t, got.Parts[0], "*")
				require.NotContains(t, got.Parts[0], "`")
			})
		}
	})

	t.Run("long summary splits without file", func(t *testing.T) {
		long := summary
		long.Text = strings.Repeat("Длинное обсуждение релиза. ", 200)
		const limit = 100
		got := command.CompletedMessage(7, long, limit)
		require.Nil(t, got.File, "notification must not fall back to a file")
		require.Greater(t, len(got.Parts), 3, "long summary must split beyond the command part cap")
		joined := strings.Join(got.Parts, "")
		require.Contains(t, joined, "Встреча #7 обработана")
		require.Contains(t, joined, long.Text)
		for _, part := range got.Parts {
			require.LessOrEqual(t, utf16Len(part), limit)
			require.NotEmpty(t, part)
		}
	})

	t.Run("long failure reason splits without file", func(t *testing.T) {
		got := command.FailedMessage(7, domain.RecoveryLimitExceeded, 40)
		require.Nil(t, got.File)
		require.Greater(t, len(got.Parts), 1)
		require.Contains(t, strings.Join(got.Parts, ""), "Повторить: retry 7")
		for _, part := range got.Parts {
			require.LessOrEqual(t, utf16Len(part), 40)
		}
	})
}
