package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// ChatRepository сохраняет вопросы и ответы владельца.
type ChatRepository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

// NewChatRepository собирает репозиторий истории вопросов.
func NewChatRepository(pool *pgxpool.Pool, timeout time.Duration) *ChatRepository {
	return &ChatRepository{pool: pool, timeout: timeout}
}

// Save записывает пару вопроса и ответа.
func (r *ChatRepository) Save(ctx context.Context, m usecase.ChatMessage) error {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	q := querierFrom(ctx, r.pool)
	if m.MeetingID == nil {
		if _, err := q.Exec(ctx,
			`INSERT INTO chat_messages (user_id, question, answer) VALUES ($1, $2, $3)`,
			m.Owner, m.Question, m.Answer); err != nil {
			return fmt.Errorf("postgres: save chat message: %w", err)
		}
		return nil
	}
	tag, err := q.Exec(ctx,
		`INSERT INTO chat_messages (user_id, meeting_id, question, answer)
		 SELECT $1, m.id, $3, $4 FROM meetings m WHERE m.id = $2 AND m.user_id = $1`,
		m.Owner, *m.MeetingID, m.Question, m.Answer)
	if err != nil {
		return fmt.Errorf("postgres: save chat message: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

var _ usecase.ChatRepository = (*ChatRepository)(nil)
