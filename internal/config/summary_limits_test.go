package config_test

import (
	"strings"
	"testing"
)

func TestLoadSummaryLimitsDefaultsAndOverrides(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.LLMChunkChars != 12000 || c.LLMMaxCalls != 16 {
		t.Fatalf("summary defaults = %d/%d, want 12000/16", c.LLMChunkChars, c.LLMMaxCalls)
	}
	c, err = load(t, map[string]string{"LLM_CHUNK_CHARS": "4000", "LLM_MAX_CALLS": "100"})
	if err != nil || c.LLMChunkChars != 4000 || c.LLMMaxCalls != 100 {
		t.Fatalf("summary overrides not applied: %+v, %v", c, err)
	}
	c, err = load(t, map[string]string{"LLM_MAX_CALLS": "1"})
	if err != nil || c.LLMMaxCalls != 1 {
		t.Fatalf("lower bound 1 must be accepted: %+v, %v", c, err)
	}
}

func TestLoadSummaryLimitsRejectInvalid(t *testing.T) {
	for _, tc := range []struct {
		name, param, value string
	}{
		{"zero chunk", "LLM_CHUNK_CHARS", "0"},
		{"negative chunk", "LLM_CHUNK_CHARS", "-1"},
		{"empty chunk", "LLM_CHUNK_CHARS", ""},
		{"fraction chunk", "LLM_CHUNK_CHARS", "1.5"},
		{"text chunk", "LLM_CHUNK_CHARS", "abc"},
		{"zero calls", "LLM_MAX_CALLS", "0"},
		{"negative calls", "LLM_MAX_CALLS", "-3"},
		{"empty calls", "LLM_MAX_CALLS", ""},
		{"fraction calls", "LLM_MAX_CALLS", "2.5"},
		{"text calls", "LLM_MAX_CALLS", "many"},
		{"calls above range", "LLM_MAX_CALLS", "101"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, map[string]string{tc.param: tc.value})
			if err == nil || !strings.Contains(err.Error(), tc.param) {
				t.Fatalf("err = %v, want mentioning %s", err, tc.param)
			}
		})
	}
}

func TestLoadSummaryBudgetMustFitDuration(t *testing.T) {
	_, err := load(t, map[string]string{"LLM_SUMMARY_TIMEOUT": "1000000h"})
	if err == nil || !strings.Contains(err.Error(), "LLM_SUMMARY_TIMEOUT") {
		t.Fatalf("err = %v, want mentioning LLM_SUMMARY_TIMEOUT", err)
	}
	c, err := load(t, map[string]string{"LLM_SUMMARY_TIMEOUT": "100000h", "LLM_MAX_CALLS": "16"})
	if err != nil || c.LLMSummaryTimeout.Hours() != 100000 {
		t.Fatalf("a timeout whose budget fits must be accepted: %+v, %v", c.LLMSummaryTimeout, err)
	}
}
