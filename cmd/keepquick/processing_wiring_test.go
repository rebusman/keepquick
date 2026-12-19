package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

type wiringJobs struct {
	usecase.JobRepository

	transitions []domain.JobStatus
}

func (j *wiringJobs) Transition(
	_ context.Context, _, _ int64, _, to domain.JobStatus, _ usecase.TransitionOpts,
) error {
	j.transitions = append(j.transitions, to)
	return nil
}

type wiringResults struct {
	usecase.ResultRepository

	transcript string
	saved      []domain.Summary
}

func (r *wiringResults) LoadForStep(context.Context, int64) (usecase.StepInput, error) {
	return usecase.StepInput{Transcript: &domain.Transcript{Text: r.transcript}}, nil
}

func (r *wiringResults) SaveSummary(_ context.Context, _ int64, s domain.Summary) error {
	r.saved = append(r.saved, s)
	return nil
}

type wiringLLM struct {
	usecase.LLM

	inputs []string
}

func (l *wiringLLM) Summarize(_ context.Context, transcript string) (domain.Summary, error) {
	l.inputs = append(l.inputs, transcript)
	return domain.Summary{Title: "t", Text: "x", Provider: "fake", Model: "fake"}, nil
}

type wiringTx struct{}

func (wiringTx) WithinTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func TestStepTimeoutCoversSummaryCalls(t *testing.T) {
	cfg := config.Config{SpeechTimeout: time.Minute, LLMSummaryTimeout: 2 * time.Minute, LLMMaxCalls: 16}
	require.Equal(t, 32*time.Minute, stepTimeout(cfg), "step budget must cover every LLM call of a summary")

	cfg.LLMMaxCalls = 1
	require.Equal(t, 2*time.Minute, stepTimeout(cfg))

	cfg = config.Config{SpeechTimeout: time.Hour, LLMSummaryTimeout: time.Minute, LLMMaxCalls: 2}
	require.Equal(t, time.Hour, stepTimeout(cfg), "the speech timeout must remain the lower bound")
}

func TestProcessOptionsEnableChunkedSummary(t *testing.T) {
	cfg := config.Config{
		SpeechTimeout: time.Minute, LLMSummaryTimeout: time.Minute, LLMChunkChars: 40, LLMMaxCalls: 16,
	}
	jobs := &wiringJobs{}
	results := &wiringResults{transcript: strings.Repeat("слово ", 15)}
	llm := &wiringLLM{}
	process := usecase.NewProcessJob(jobs, results, nil, llm, wiringTx{},
		cfg.SpeechTimeout, cfg.LLMSummaryTimeout, processOptions(cfg, config.Providers{})...)

	status, err := process.ProcessJob(t.Context(), domain.Job{
		ID: 1, MeetingID: 10, ClaimID: 1, Status: domain.StatusTranscribed,
	})

	require.NoError(t, err)
	require.Equal(t, domain.StatusSummarized, status)
	require.Len(t, llm.inputs, 4, "a long transcript must be summarized in three parts and then folded once")
	for _, input := range llm.inputs[:len(llm.inputs)-1] {
		require.LessOrEqual(t, len([]rune(input)), cfg.LLMChunkChars)
	}
	require.Len(t, results.saved, 1)
	require.Equal(t, []domain.JobStatus{domain.StatusSummarized}, jobs.transitions)
}

func TestProcessOptionsLimitSummaryCalls(t *testing.T) {
	cfg := config.Config{
		SpeechTimeout: time.Minute, LLMSummaryTimeout: time.Minute, LLMChunkChars: 5, LLMMaxCalls: 3,
	}
	results := &wiringResults{transcript: strings.Repeat("слово ", 30)}
	llm := &wiringLLM{}
	jobs := &wiringJobs{}
	process := usecase.NewProcessJob(jobs, results, nil, llm, wiringTx{},
		cfg.SpeechTimeout, cfg.LLMSummaryTimeout, processOptions(cfg, config.Providers{})...)

	status, err := process.ProcessJob(t.Context(), domain.Job{
		ID: 1, MeetingID: 10, ClaimID: 1, Status: domain.StatusTranscribed,
	})

	require.NoError(t, err)
	require.Equal(t, domain.StatusFailed, status, "a transcript beyond the call limit is a terminal failure")
	require.Equal(t, []domain.JobStatus{domain.StatusFailed}, jobs.transitions)
	require.Empty(t, llm.inputs, "the call budget must be checked before any LLM call")
	require.Empty(t, results.saved)
}
