//nolint:testpackage // depguard: тестовые порты находятся в том же пакете.
package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"keepquick/internal/domain"
)

type searchFake struct {
	owner int64
	query SearchQuery
	hits  []SearchHit
	err   error
}

func (f *searchFake) Search(_ context.Context, owner int64, q SearchQuery) ([]SearchHit, error) {
	f.owner, f.query = owner, q
	return f.hits, f.err
}

func TestSearchMeetings(t *testing.T) {
	created := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	hits := []SearchHit{{
		ID: 42, CreatedAt: created, Status: domain.StatusCompleted,
		Snippet: "К " + MarkStart + "релизу" + MarkStop + " готовим отчёт",
	}}
	f := &searchFake{hits: hits}
	s := NewMeetingSearcher(f, 7)
	got, err := s.SearchMeetings(t.Context(), 10, `"ротация ключей"`)
	if err != nil || len(got) != 1 || got[0].ID != 42 || got[0].Snippet != hits[0].Snippet {
		t.Fatalf("hits = %+v, %v", got, err)
	}
	if f.owner != 10 || f.query.Query != `"ротация ключей"` || f.query.Limit != 7 {
		t.Fatalf("port received owner=%d query=%+v", f.owner, f.query)
	}
}

func TestSearchMeetingsEmptyAndError(t *testing.T) {
	f := &searchFake{}
	s := NewMeetingSearcher(f, 5)
	got, err := s.SearchMeetings(t.Context(), 10, "абракадабра")
	if err != nil || len(got) != 0 {
		t.Fatalf("empty search = %+v, %v", got, err)
	}
	f.err = domain.ErrNotFound
	if _, err = s.SearchMeetings(t.Context(), 10, "релиз"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("wrapped error = %v", err)
	}
}
