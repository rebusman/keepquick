//nolint:testpackage // Контракт ошибок тестируется в пакете
package usecase

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

func TestClassifyProviderHTTPError(t *testing.T) {
	tests := []struct {
		status int
		want   error
	}{
		{400, ErrProviderConfig},
		{401, ErrProviderAuth},
		{403, ErrProviderAuth},
		{408, ErrProviderTimeout},
		{413, ErrUnsupportedInput},
		{415, ErrUnsupportedInput},
		{422, ErrUnsupportedInput},
		{429, ErrRateLimited},
		{404, ErrProviderConfig},
		{410, ErrProviderConfig},
		{425, ErrUnavailable},
		{503, ErrUnavailable},
	}
	for _, tt := range tests {
		if got := ClassifyHTTPError(tt.status, ""); !errors.Is(got, tt.want) {
			t.Errorf("HTTP %d: error = %v, want %v", tt.status, got, tt.want)
		}
	}
	err := ClassifyHTTPError(429, " 15 ")
	rate, ok := errors.AsType[RateLimitError](err)
	if !ok || rate.Delay != 15*time.Second {
		t.Fatalf("delta Retry-After = %+v, want 15s", rate)
	}
	err = ClassifyHTTPError(429, "Wed, 09 Dec 2026 10:00:00 GMT")
	rate, ok = errors.AsType[RateLimitError](err)
	want := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if !ok || !rate.Until.Equal(want) {
		t.Fatalf("date Retry-After = %+v, want %s", rate, want)
	}
}

// timeoutNetError — сетевая ошибка с признаком таймаута.
type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

func TestClassifyBodyError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want error
	}{
		{"deadline", context.DeadlineExceeded, ErrProviderTimeout},
		{"wrapped deadline", fmt.Errorf("read body: %w", context.DeadlineExceeded), ErrProviderTimeout},
		{"network timeout", fmt.Errorf("read body: %w", timeoutNetError{}), ErrProviderTimeout},
		{"cancelled by shutdown", context.Canceled, context.Canceled},
		{"wrapped cancellation", fmt.Errorf("read body: %w", context.Canceled), context.Canceled},
		{"undecodable body", errors.New("invalid character 'x'"), ErrInvalidResponse},
		{"truncated body", io.ErrUnexpectedEOF, ErrInvalidResponse},
		{"wrapped truncated body", fmt.Errorf("read body: %w", io.ErrUnexpectedEOF), ErrInvalidResponse},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ClassifyBodyError(tt.err)
			if !errors.Is(got, tt.want) {
				t.Fatalf("ClassifyBodyError(%v) = %v, want %v", tt.err, got, tt.want)
			}
			if errors.Is(tt.want, context.Canceled) && errors.Is(got, ErrInvalidResponse) {
				t.Fatal("cancellation must not become an invalid response")
			}
		})
	}
}
