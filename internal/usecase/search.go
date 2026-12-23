package usecase

import (
	"context"
	"fmt"
	"time"

	"keepquick/internal/domain"
)

// Нейтральные маркеры совпадения во фрагменте; видимое выделение добавляет presenter.
const (
	MarkStart = "\x01"
	MarkStop  = "\x02"
)

// SearchQuery — исходная строка пользователя с кавычками и лимит выдачи.
type SearchQuery struct {
	Query    string
	Keywords []string
	Limit    int
}

// SearchHit — одна найденная встреча со статусом задачи и фрагментом совпадения.
type SearchHit struct {
	ID        int64
	CreatedAt time.Time
	Status    domain.JobStatus
	Snippet   string
}

// MeetingSearcher работает поверх узкого порта поиска.
type MeetingSearcher struct {
	search MeetingSearch
	limit  int
}

// NewMeetingSearcher собирает поиск с лимитом выдачи из конфигурации.
func NewMeetingSearcher(search MeetingSearch, limit int) *MeetingSearcher {
	return &MeetingSearcher{search: search, limit: limit}
}

// SearchMeetings передаёт запрос владельца без изменения строки и кавычек.
func (s *MeetingSearcher) SearchMeetings(ctx context.Context, owner int64, query string) ([]SearchHit, error) {
	hits, err := s.search.Search(ctx, owner, SearchQuery{Query: query, Limit: s.limit})
	if err != nil {
		return nil, fmt.Errorf("search meetings: %w", err)
	}
	return hits, nil
}
