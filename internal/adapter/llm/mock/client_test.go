package mock_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"keepquick/internal/adapter/llm/mock"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func TestSummarizeStructure(t *testing.T) {
	c := mock.New(0)
	s, err := c.Summarize(context.Background(), "Обсудили релиз в пятницу.")
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}
	if _, err = domain.NewSummary(s); err != nil {
		t.Fatalf("summary must pass the shared structure rule: %v", err)
	}
	if s.Title == "" || s.Text == "" {
		t.Fatalf("title and text must be set: %+v", s)
	}
	if s.Provider != mock.Provider || s.Model != mock.Model {
		t.Fatalf("provider/model = %q/%q, want mock/mock", s.Provider, s.Model)
	}
}

func TestAnswerByMaterials(t *testing.T) {
	c := mock.New(0)
	withDocs, err := c.Answer(context.Background(), "Что решили по релизу?",
		[]usecase.ContextDoc{{MeetingID: 1, Text: "материал встречи"}})
	if err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if withDocs == "" {
		t.Fatal("answer with materials must not be empty")
	}
	noDocs, err := c.Answer(context.Background(), "Что решили по релизу?", nil)
	if err != nil {
		t.Fatalf("Answer: %v", err)
	}
	if noDocs == withDocs {
		t.Fatal("answer without materials must differ from answer with materials")
	}
}

func TestSummarizeDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		delay := 3 * time.Second
		client := mock.New(delay)
		start := time.Now()
		if _, err := client.Summarize(t.Context(), "text"); err != nil {
			t.Fatalf("Summarize: %v", err)
		}
		if elapsed := time.Since(start); elapsed != delay {
			t.Fatalf("Summarize took %v, want %v", elapsed, delay)
		}
	})
}

func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := mock.New(time.Hour)
	if _, err := c.Summarize(ctx, "text"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Summarize err = %v, want context.Canceled", err)
	}
	docs := []usecase.ContextDoc{{MeetingID: 1, Text: "doc"}}
	if _, err := c.Answer(ctx, "q", docs); !errors.Is(err, context.Canceled) {
		t.Fatalf("Answer err = %v, want context.Canceled", err)
	}
}
