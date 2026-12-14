//nolint:testpackage // depguard: тестовые порты находятся в том же пакете.
package usecase

import (
	"context"
	"errors"
	"math"
	"testing"

	"keepquick/internal/domain"
)

type queryFake struct {
	owner, offset, id int64
	limit             int
	content           MeetingContent
	total             int64
}

func (f *queryFake) ListByOwner(_ context.Context, owner, offset int64, limit int) ([]MeetingView, error) {
	f.owner, f.offset, f.limit = owner, offset, limit
	if offset > 0 {
		return nil, nil
	}
	return []MeetingView{{ID: 1}, {ID: 2}, {ID: 3}}, nil
}

func (f *queryFake) CountByOwner(_ context.Context, owner int64) (int64, error) {
	f.owner = owner
	return f.total, nil
}

func (f *queryFake) ReadStatus(_ context.Context, owner, id int64) (StatusView, error) {
	f.owner, f.id = owner, id
	return StatusView{}, domain.ErrNotFound
}

func (f *queryFake) ReadContent(_ context.Context, owner, id int64) (MeetingContent, error) {
	f.owner, f.id = owner, id
	return f.content, nil
}

func TestMeetingQueries(t *testing.T) {
	f := &queryFake{total: 3}
	q := NewMeetingQueries(f, 2)
	ctx := t.Context()
	first, err := q.ListMeetings(ctx, 10, 1)
	if err != nil || len(first.Items) != 2 || !first.HasNext || f.offset != 0 {
		t.Fatalf("first page = %+v, %v (offset %d)", first, err, f.offset)
	}
	empty, err := q.ListMeetings(ctx, 10, 3)
	if err != nil || empty.LastPage != 2 || f.owner != 10 || f.offset != 4 || f.limit != 3 {
		t.Fatalf("second query parameters = %+v, %v", f, err)
	}
	for _, page := range []int64{0, math.MaxInt64} {
		if _, pageErr := q.ListMeetings(ctx, 10, page); !errors.Is(pageErr, ErrInvalidPage) {
			t.Fatalf("page %d: %v", page, pageErr)
		}
	}
	_, statusErr := q.GetStatus(ctx, 12, 21)
	if !errors.Is(statusErr, domain.ErrNotFound) || f.owner != 12 || f.id != 21 {
		t.Fatalf("owner-scoped status = %+v, %v", f, statusErr)
	}
	content, err := q.GetMeeting(ctx, 11, 22)
	if err != nil || content.Transcript != nil || f.owner != 11 || f.id != 22 {
		t.Fatalf("unrecognized meeting = %+v, %v", content, err)
	}
	f.content.Transcript = new("")
	content, err = q.GetMeeting(ctx, 11, 22)
	if err != nil || content.Transcript == nil || *content.Transcript != "" {
		t.Fatalf("saved empty transcript = %+v, %v", content, err)
	}
}
