// Package mock — тестовый LLM-клиент: подготовленная выжимка и ответ по материалам.
package mock

import (
	"context"
	"fmt"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// Provider и Model, сохраняемые в результате тестового клиента.
const (
	Provider = "mock"
	Model    = "mock"
)

// Client возвращает подготовленную выжимку и ответ с настраиваемой задержкой, без сетевых вызовов.
type Client struct {
	delay time.Duration
}

// New собирает тестовый LLM-клиент с задержкой ответа.
func New(delay time.Duration) *Client {
	return &Client{delay: delay}
}

// Summarize строит подготовленную выжимку и проверяет её единым правилом домена.
func (c *Client) Summarize(ctx context.Context, _ string) (domain.Summary, error) {
	if err := wait(ctx, c.delay); err != nil {
		return domain.Summary{}, err
	}
	s, err := domain.NewSummary(domain.Summary{
		Title:       "Тестовая встреча",
		Text:        "Подготовленная выжимка тестового LLM-клиента.",
		KeyPoints:   []string{"Обсуждены текущие задачи"},
		Decisions:   []string{"Продолжить работу по плану"},
		ActionItems: []string{"Подготовить следующий статус"},
		Provider:    Provider,
		Model:       Model,
	})
	if err != nil {
		return domain.Summary{}, fmt.Errorf("mock llm: %w", err)
	}
	return s, nil
}

// Answer возвращает подготовленный ответ по переданным материалам.
func (c *Client) Answer(ctx context.Context, question string, docs []usecase.ContextDoc) (string, error) {
	if err := wait(ctx, c.delay); err != nil {
		return "", err
	}
	if len(docs) == 0 {
		return "В сохранённых встречах ответа не найдено.", nil
	}
	return "Подготовленный ответ по материалам на вопрос: " + question, nil
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("mock llm: %w", err)
		}
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("mock llm: %w", ctx.Err())
	case <-t.C:
		return nil
	}
}

var (
	_ usecase.LLM      = (*Client)(nil)
	_ usecase.Answerer = (*Client)(nil)
)
