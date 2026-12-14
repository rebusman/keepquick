package domain

import "unicode"

// Transcript — распознанный текст встречи с указанием провайдера и модели.
type Transcript struct {
	Text     string
	Language string
	Provider string
	Model    string
}

// tailWindowDivisor задаёт долю окна (1/5 = 20 %), в которой ищется пробел для границы части.
const tailWindowDivisor = 5

// SplitTranscript делит текст на части не длиннее limit рун.
func SplitTranscript(text string, limit int) []string {
	if text == "" {
		return nil
	}
	runes := []rune(text)
	if limit <= 0 || len(runes) <= limit {
		return []string{string(runes)}
	}
	tail := max(1, limit/tailWindowDivisor)
	parts := make([]string, 0, len(runes)/limit+1)
	for len(runes) > 0 {
		if len(runes) <= limit {
			if !isBlank(runes) {
				parts = append(parts, string(runes))
			}
			return parts
		}
		boundary := limit
		for i := limit - 1; i >= limit-tail; i-- {
			if unicode.IsSpace(runes[i]) {
				boundary = i + 1
				break
			}
		}
		parts = append(parts, string(runes[:boundary]))
		runes = runes[boundary:]
	}
	return parts
}

// isBlank сообщает, что фрагмент состоит только из пробельных символов.
func isBlank(runes []rune) bool {
	for _, r := range runes {
		if !unicode.IsSpace(r) {
			return false
		}
	}
	return true
}
