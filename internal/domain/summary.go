package domain

import (
	"fmt"
	"strings"
)

// NoSpeechText — содержимое выжимки записи без речи.
const NoSpeechText = "Речь не распознана"

// Summary — выжимка встречи с указанием провайдера и модели.
type Summary struct {
	Title         string
	Text          string
	KeyPoints     []string
	Decisions     []string
	ActionItems   []string
	Provider      string
	Model         string
	PromptVersion string
}

// NewSummary проверяет структуру выжимки единым правилом для любого клиента, включая тестовый.
func NewSummary(s Summary) (Summary, error) {
	if strings.TrimSpace(s.Title) == "" {
		return Summary{}, fmt.Errorf("%w: title is required", ErrInvalidSummary)
	}
	if strings.TrimSpace(s.Text) == "" {
		return Summary{}, fmt.Errorf("%w: text is required", ErrInvalidSummary)
	}
	if s.KeyPoints == nil {
		s.KeyPoints = []string{}
	}
	if s.Decisions == nil {
		s.Decisions = []string{}
	}
	if s.ActionItems == nil {
		s.ActionItems = []string{}
	}
	return s, nil
}
