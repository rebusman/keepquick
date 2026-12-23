//nolint:testpackage // depguard domain разрешает только stdlib: внешний тест импортировал бы домен.
package domain

import (
	"errors"
	"testing"
)

func TestNewSummary(t *testing.T) {
	cases := []struct {
		name    string
		in      Summary
		wantErr error
	}{
		{
			name: "full structure",
			in: Summary{
				Title: "Планёрка", Text: "Обсудили релиз.",
				KeyPoints:   []string{"релиз в пятницу"},
				Decisions:   []string{"перенести миграцию"},
				ActionItems: []string{"подготовить стенд"},
				Provider:    "mock", Model: "mock",
			},
		},
		{
			name: "missing lists become empty",
			in:   Summary{Title: "Планёрка", Text: "Обсудили релиз.", Provider: "mock"},
		},
		{
			name:    "empty title",
			in:      Summary{Text: "Обсудили релиз."},
			wantErr: ErrInvalidSummary,
		},
		{
			name:    "blank title",
			in:      Summary{Title: "  ", Text: "Обсудили релиз."},
			wantErr: ErrInvalidSummary,
		},
		{
			name:    "empty text",
			in:      Summary{Title: "Планёрка"},
			wantErr: ErrInvalidSummary,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewSummary(tc.in)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("NewSummary() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if got.KeyPoints == nil || got.Decisions == nil || got.ActionItems == nil {
				t.Fatalf("lists must be non-nil after soft parse: %+v", got)
			}
			if got.Provider != tc.in.Provider || got.Model != tc.in.Model {
				t.Fatalf("provider/model must be preserved: got %q/%q", got.Provider, got.Model)
			}
		})
	}
}

func TestNoSpeechSummary(t *testing.T) {
	s, err := NewSummary(Summary{Title: NoSpeechText, Text: NoSpeechText, Provider: "system"})
	if err != nil {
		t.Fatalf("no-speech summary must pass the shared rule: %v", err)
	}
	if s.Text != "Речь не распознана" {
		t.Fatalf("NoSpeechText = %q, want «Речь не распознана»", s.Text)
	}
}
