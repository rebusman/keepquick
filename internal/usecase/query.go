package usecase

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"keepquick/internal/domain"
)

// ErrInvalidPage сообщает о непредставимом номере страницы.
var ErrInvalidPage = errors.New("invalid page")

// MeetingView содержит поля строки списка встреч.
type MeetingView struct {
	ID        int64
	CreatedAt time.Time
	Title     string
	Status    domain.JobStatus
}

// MeetingPage содержит строки и навигацию. LastPage заполняется для пустой страницы.
type MeetingPage struct {
	Items    []MeetingView
	HasNext  bool
	LastPage int64
}

// StatusView содержит состояние обработки встречи.
type StatusView struct {
	ID          int64
	Status      domain.JobStatus
	CreatedAt   time.Time
	ChangedAt   time.Time
	Attempts    int
	ErrorCode   string
	NextAttempt *time.Time
}

// MeetingContent содержит сохранённые результаты обработки.
type MeetingContent struct {
	Status     domain.JobStatus
	Transcript *string
	Summary    *domain.Summary
}

// MeetingQueries реализует пользовательские запросы.
type MeetingQueries struct {
	reader   MeetingReader
	pageSize int
}

// NewMeetingQueries собирает запросы с положительным размером страницы.
func NewMeetingQueries(reader MeetingReader, pageSize int) *MeetingQueries {
	return &MeetingQueries{reader: reader, pageSize: pageSize}
}

// ListMeetings возвращает страницу, номер которой начинается с единицы.
func (q *MeetingQueries) ListMeetings(ctx context.Context, owner, page int64) (MeetingPage, error) {
	if page < 1 || q.pageSize < 1 || page-1 > math.MaxInt64/int64(q.pageSize) {
		return MeetingPage{}, ErrInvalidPage
	}
	items, err := q.reader.ListByOwner(ctx, owner, (page-1)*int64(q.pageSize), q.pageSize+1)
	if err != nil {
		return MeetingPage{}, fmt.Errorf("list meetings: %w", err)
	}
	if len(items) > q.pageSize {
		return MeetingPage{Items: items[:q.pageSize], HasNext: true}, nil
	}
	if len(items) != 0 || page == 1 {
		return MeetingPage{Items: items}, nil
	}
	total, err := q.reader.CountByOwner(ctx, owner)
	if err != nil {
		return MeetingPage{}, fmt.Errorf("count meetings: %w", err)
	}
	if total == 0 {
		return MeetingPage{}, nil
	}
	return MeetingPage{LastPage: (total-1)/int64(q.pageSize) + 1}, nil
}

// GetStatus возвращает статус встречи владельца.
func (q *MeetingQueries) GetStatus(ctx context.Context, owner, id int64) (StatusView, error) {
	status, err := q.reader.ReadStatus(ctx, owner, id)
	if err != nil {
		return StatusView{}, fmt.Errorf("get meeting status: %w", err)
	}
	return status, nil
}

// GetMeeting возвращает сохранённые результаты встречи владельца.
func (q *MeetingQueries) GetMeeting(ctx context.Context, owner, id int64) (MeetingContent, error) {
	content, err := q.reader.ReadContent(ctx, owner, id)
	if err != nil {
		return MeetingContent{}, fmt.Errorf("get meeting content: %w", err)
	}
	return content, nil
}
