package metrics_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"keepquick/internal/domain"
	"keepquick/internal/infra/logger"
	"keepquick/internal/infra/metrics"
	"keepquick/internal/usecase"
)

func TestMetrics(t *testing.T) {
	m := metrics.New()
	m.SetQueue(
		usecase.QueueStats{
			ByStatus: map[domain.JobStatus]int64{
				domain.StatusCreated:     4,
				domain.StatusProcessing:  0,
				domain.StatusTranscribed: 0,
				domain.StatusSummarized:  0,
				domain.StatusCompleted:   0,
				domain.StatusFailed:      0,
			},
			OldestUnfinishedAge: time.Minute,
		},
	)
	m.WorkerBusy(1)
	m.WorkerBusy(-1)
	m.StepFinished("recognize", time.Second)
	m.JobFinished("completed")
	if err := testutil.GatherAndCompare(
		m.Registry,
		strings.NewReader(`# HELP keepquick_workers_busy Workers currently processing jobs.
# TYPE keepquick_workers_busy gauge
keepquick_workers_busy 0
# HELP keepquick_queue_oldest_seconds Age of the oldest unfinished job.
# TYPE keepquick_queue_oldest_seconds gauge
keepquick_queue_oldest_seconds 60
`),
		"keepquick_workers_busy",
		"keepquick_queue_oldest_seconds",
	); err != nil {
		t.Fatal(err)
	}
	m.SetQueue(usecase.QueueStats{})
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "keepquick_jobs" {
			if len(family.GetMetric()) != 6 {
				t.Fatal("missing status series")
			}
			for _, metric := range family.GetMetric() {
				if metric.GetGauge().GetValue() != 0 {
					t.Fatal("stale status gauge")
				}
			}
		}
	}
	_ = metrics.New()
}

type provider struct{ err error }

func (p provider) Submit(context.Context, domain.AudioRef) (usecase.SpeechOperation, error) {
	return usecase.SpeechOperation{ID: "private-operation"}, p.err
}
func (p provider) Result(context.Context, string) (domain.Transcript, error) {
	return domain.Transcript{Text: "private-transcript"}, p.err
}
func (p provider) Status(context.Context, string) (bool, error) { return true, p.err }
func (p provider) Summarize(context.Context, string) (domain.Summary, error) {
	return domain.Summary{}, p.err
}
func (p provider) Answer(context.Context, string, []usecase.ContextDoc) (string, error) {
	return "private-answer", p.err
}

func TestProviderObservations(t *testing.T) {
	for _, tc := range []struct {
		err    error
		result string
	}{
		{nil, "ok"}, {context.Canceled, "canceled"}, {context.DeadlineExceeded, "timeout"},
		{usecase.ErrProviderTimeout, "timeout"}, {usecase.ErrRateLimited, "provider_rate_limited"},
		{usecase.ErrUnavailable, "provider_unavailable"}, {usecase.ErrSpeechOperationFailed, "provider_unavailable"},
		{usecase.ErrInvalidResponse, "provider_invalid_response"}, {usecase.ErrUnsupportedInput, "unsupported_format"},
		{usecase.ErrProviderAuth, "provider_misconfigured"}, {errors.New("private-driver"), "provider_error"},
	} {
		t.Run(tc.result+fmt.Sprint(tc.err), func(t *testing.T) {
			var logs bytes.Buffer
			m := metrics.New()
			inner := provider{err: tc.err}
			if tc.err != nil {
				inner.err = fmt.Errorf("private-driver: %w", tc.err)
			}
			ctx := usecase.WithLogAttrs(t.Context(), slog.Int64("job_id", 7))
			speech := m.Speech(inner, "mock", logger.New(&logs, "debug"))
			_, err := speech.Submit(ctx, domain.AudioRef{Key: "private-file"})
			if !errors.Is(err, tc.err) {
				t.Fatal("decorator changed error")
			}
			_, _ = speech.Result(ctx, "private-operation")
			async, ok := speech.(usecase.AsyncSpeechRecognizer)
			if !ok {
				t.Fatal("lost async capability")
			}
			_, _ = async.Status(ctx, "private-operation")
			llm := m.LLM(inner, "mock", logger.New(&logs, "debug"))
			_, _ = llm.Summarize(ctx, "private-transcript")
			_, _ = llm.Answer(ctx, "private-question", []usecase.ContextDoc{{Text: "private-doc"}})
			assertProviderLogs(t, logs.String(), tc.result)
			count, err := testutil.GatherAndCount(m.Registry, "keepquick_provider_requests_total")
			if err != nil || count != 2 {
				t.Fatalf("provider collector: %d %v", count, err)
			}
			expected := fmt.Sprintf(`# HELP keepquick_provider_requests_total Provider calls by result.
# TYPE keepquick_provider_requests_total counter
keepquick_provider_requests_total{client="speech",provider="mock",result="%s"} 3
keepquick_provider_requests_total{client="llm",provider="mock",result="%s"} 2
`, tc.result, tc.result)
			if err = testutil.GatherAndCompare(
				m.Registry,
				strings.NewReader(expected),
				"keepquick_provider_requests_total",
			); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func assertProviderLogs(t *testing.T, logs, result string) {
	t.Helper()
	for _, secret := range []string{"private-driver", "private-operation", "private-file", "private-transcript", "private-question", "private-doc", "private-answer"} {
		if strings.Contains(logs, secret) {
			t.Fatal("provider log disclosed content")
		}
	}
	for _, field := range []string{`"job_id":7`, `"provider":"mock"`, `"duration_ms":`, `"operation":`, `"result":"` + result + `"`} {
		if !strings.Contains(logs, field) {
			t.Fatalf("missing %s: %s", field, logs)
		}
	}
}
