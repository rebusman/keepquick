package mock_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"keepquick/internal/adapter/speech/mock"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func writeTranscript(t *testing.T, dir, name, text string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
		t.Fatalf("write transcript: %v", err)
	}
}

func submitResult(t *testing.T, c *mock.Client, sourceName string) domain.Transcript {
	t.Helper()
	op, err := c.Submit(context.Background(), domain.AudioRef{SourceName: sourceName})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if !op.Completed {
		t.Fatalf("mock operation must complete immediately, got %+v", op)
	}
	tr, err := c.Result(context.Background(), op.ID)
	if err != nil {
		t.Fatalf("Result: %v", err)
	}
	return tr
}

func TestSelectBySourceName(t *testing.T) {
	dir := t.TempDir()
	writeTranscript(t, dir, "standup.txt", "Обсудили релиз в пятницу.")
	c := mock.New(dir, 0)

	tr := submitResult(t, c, "standup.ogg")
	if tr.Text != "Обсудили релиз в пятницу." {
		t.Fatalf("Text = %q, want prepared transcript", tr.Text)
	}
	if tr.Provider != mock.Provider || tr.Model != mock.Model {
		t.Fatalf("provider/model = %q/%q, want mock/mock", tr.Provider, tr.Model)
	}
}

func TestDefaultTranscript(t *testing.T) {
	dir := t.TempDir()
	c := mock.New(dir, 0)

	for _, name := range []string{"", "unknown.ogg"} {
		tr := submitResult(t, c, name)
		if tr.Text == "" {
			t.Fatalf("source %q: expected default transcript, got empty", name)
		}
	}
}

func TestEmptyFileGivesEmptyText(t *testing.T) {
	dir := t.TempDir()
	writeTranscript(t, dir, "silence.txt", "")
	c := mock.New(dir, 0)

	tr := submitResult(t, c, "silence.ogg")
	if tr.Text != "" {
		t.Fatalf("Text = %q, want empty for silent recording", tr.Text)
	}
}

func TestFailFileUnavailable(t *testing.T) {
	c := mock.New(t.TempDir(), 0)
	_, err := c.Submit(context.Background(), domain.AudioRef{SourceName: "fail_unavailable.ogg"})
	if !errors.Is(err, usecase.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func TestResultConsumesOperation(t *testing.T) {
	c := mock.New(t.TempDir(), 0)
	op, err := c.Submit(context.Background(), domain.AudioRef{})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if _, err = c.Result(context.Background(), op.ID); err != nil {
		t.Fatalf("Result: %v", err)
	}
	if _, err = c.Result(context.Background(), op.ID); !errors.Is(err, usecase.ErrUnavailable) {
		t.Fatalf("second Result = %v, want unknown operation after consumption", err)
	}
}

func TestDelayAndCancel(t *testing.T) {
	c := mock.New(t.TempDir(), 40*time.Millisecond)
	start := time.Now()
	if _, err := c.Submit(context.Background(), domain.AudioRef{}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("returned after %v, want at least 40ms delay", elapsed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	slow := mock.New(t.TempDir(), time.Hour)
	if _, err := slow.Submit(ctx, domain.AudioRef{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
