//nolint:testpackage // depguard domain разрешает только stdlib: внешний тест импортировал бы домен.
package domain

import (
	"slices"
	"testing"
)

func TestCanTransition(t *testing.T) {
	allowed := map[JobStatus][]JobStatus{
		StatusCreated:     {StatusProcessing},
		StatusProcessing:  {StatusTranscribed, StatusCreated, StatusFailed},
		StatusTranscribed: {StatusSummarized, StatusCreated, StatusFailed},
		StatusSummarized:  {StatusCompleted, StatusCreated, StatusFailed},
		StatusFailed:      {StatusCreated},
		StatusCompleted:   {},
	}
	all := []JobStatus{
		StatusCreated, StatusProcessing, StatusTranscribed,
		StatusSummarized, StatusCompleted, StatusFailed,
	}
	for _, from := range all {
		for _, to := range all {
			want := slices.Contains(allowed[from], to)
			if got := CanTransition(from, to); got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
		}
	}
	if CanTransition("unknown", StatusCreated) {
		t.Error("unknown source status must not allow transitions")
	}
}

func TestNextStep(t *testing.T) {
	cases := []struct {
		name            string
		transcriptSaved bool
		summarySaved    bool
		want            Step
	}{
		{"nothing saved", false, false, StepRecognize},
		{"transcript saved", true, false, StepSummarize},
		{"both saved", true, true, StepComplete},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NextStep(tc.transcriptSaved, tc.summarySaved); got != tc.want {
				t.Fatalf("NextStep(%v, %v) = %v, want %v", tc.transcriptSaved, tc.summarySaved, got, tc.want)
			}
		})
	}
}
