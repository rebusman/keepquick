//nolint:testpackage // Tests use local fake ports; usecase must remain stdlib-only.
package usecase

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type correlationHandler struct{ slog.Handler }

func (h correlationHandler) Handle(ctx context.Context, record slog.Record) error {
	record.AddAttrs(LogAttrs(ctx)...)
	return h.Handler.Handle(ctx, record)
}

func TestProcessSafeLogs(t *testing.T) {
	for _, fail := range []bool{false, true} {
		var logs bytes.Buffer
		logger := slog.New(correlationHandler{Handler: slog.NewJSONHandler(&logs, nil)})
		f := newProcFixture()
		f.results.input.Owner.ID = 7
		f.speech.result.Text = "private-transcript"
		f.uc.logger = logger
		f.uc.logClock = &stepLogClock{}
		if fail {
			f.speech.submitErr = fmt.Errorf("private-driver: %w", ErrProviderAuth)
			WithProviderRetries(domain.RetryPolicy{MaxAttempts: 1}, func() float64 { return 0 })(f.uc)
		}
		_, err := f.uc.ProcessJob(t.Context(), domain.Job{ID: 2, MeetingID: 3, Status: domain.StatusProcessing})
		if err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{`"job_id":2`, `"meeting_id":3`, `"user_id":7`, `"attempt":0`, `"duration_ms":`} {
			if !strings.Contains(logs.String(), field) {
				t.Fatalf("missing %s", field)
			}
		}
		if strings.Contains(logs.String(), "private-") {
			t.Fatal("content leaked into logs")
		}
		if fail &&
			(!strings.Contains(logs.String(), `"level":"WARN"`) || !strings.Contains(logs.String(), `"level":"ERROR"`)) {
			t.Fatal("missing failure events")
		}
	}
}

func TestRegistrationAndUploadLogs(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(correlationHandler{Handler: slog.NewJSONHandler(&logs, nil)})
	uc := NewUserUseCase(newFakeUserRepo(), logger)
	_, err := uc.RegisterUser(t.Context(), domain.PlatformTelegram, "private-user-token")
	if err != nil {
		t.Fatal(err)
	}
	f := newUploadFixture(1024)
	f.uc.logger = logger
	_, err = f.uc.UploadMeeting(
		t.Context(),
		7,
		UploadInput{Format: "ogg", Content: strings.NewReader("OggS private-recording")},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []string{"user registered", "file received", "job created", "user_id", "meeting_id", "job_id"} {
		if !strings.Contains(logs.String(), event) {
			t.Fatalf("missing %s", event)
		}
	}
	if strings.Contains(logs.String(), "private-") {
		t.Fatal("upload disclosed content")
	}
}

func TestLogAttrsAreIsolated(t *testing.T) {
	ctx := WithLogAttrs(t.Context(), slog.Int64("job_id", 7))
	child := WithLogAttrs(ctx, slog.Int64("meeting_id", 3))
	attrs := LogAttrs(child)
	attrs[0] = slog.Duration("changed", time.Second)
	if len(LogAttrs(ctx)) != 1 || LogAttrs(child)[0].Value.Int64() != 7 {
		t.Fatal("attributes mutated")
	}
}

type stepLogClock struct {
	calls int
	start time.Time
}

func (c *stepLogClock) Now() time.Time {
	value := c.start.Add(time.Duration(c.calls) * 1500 * time.Millisecond)
	c.calls++
	return value
}

func TestProcessLogDurationUsesClock(t *testing.T) {
	f := newProcFixture()
	clock := &stepLogClock{start: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)}
	var logs bytes.Buffer
	WithSpeechPolling(clock, time.Second, time.Minute)(f.uc)
	WithProcessLogger(slog.New(slog.NewJSONHandler(&logs, nil)), clock)(f.uc)
	status, err := f.uc.ProcessJob(t.Context(), domain.Job{ID: 1, MeetingID: 2, Status: domain.StatusSummarized})
	if err != nil || status != domain.StatusCompleted {
		t.Fatalf("complete: %s %v", status, err)
	}
	var record map[string]any
	if err = json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record["duration_ms"] != float64(1500) || clock.calls != 2 {
		t.Fatalf("duration=%v clock calls=%d, want 1500 and 2", record["duration_ms"], clock.calls)
	}
}

func TestProcessLogErrorCodePreservesKnownCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		code  string
	}{
		{"timeout", ErrProviderTimeout, "timeout"},
		{"rate limited", ErrRateLimited, "provider_rate_limited"},
		{"lease lost", domain.ErrLeaseLost, "lease_lost"},
		{"cancelled", context.Canceled, "canceled"},
		{"unknown", errors.New("private-driver"), "job_step_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newProcFixture()
			var logs bytes.Buffer
			f.uc.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			f.uc.logClock = &stepLogClock{}
			f.speech.submitErr = fmt.Errorf("private-payload: %w", tc.cause)
			_, err := f.uc.ProcessJob(t.Context(), domain.Job{ID: 1, MeetingID: 2, Status: domain.StatusProcessing})
			if !errors.Is(err, tc.cause) {
				t.Fatalf("error not preserved: %v", err)
			}
			var record map[string]any
			if err = json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record["error_code"] != tc.code || strings.Contains(logs.String(), "private-") {
				t.Fatalf("wrong or unsafe error code: %s", logs.String())
			}
		})
	}
}
