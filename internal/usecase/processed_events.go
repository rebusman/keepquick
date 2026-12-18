package usecase

import (
	"context"
	"fmt"
	"time"
)

// ProcessedEventsPurge удаляет записи реестра обработанных событий старше срока хранения.
type ProcessedEventsPurge struct {
	repo  ProcessedEventPurger
	clock Clock
	ttl   time.Duration
}

// NewProcessedEventsPurge собирает сценарий очистки реестра со сроком хранения ttl.
func NewProcessedEventsPurge(repo ProcessedEventPurger, clock Clock, ttl time.Duration) *ProcessedEventsPurge {
	return &ProcessedEventsPurge{repo: repo, clock: clock, ttl: ttl}
}

// Purge выполняет один проход очистки и возвращает число удалённых записей.
func (p *ProcessedEventsPurge) Purge(ctx context.Context) (int64, error) {
	n, err := p.repo.PurgeProcessedEvents(ctx, p.clock.Now().Add(-p.ttl))
	if err != nil {
		return 0, fmt.Errorf("purge processed events: %w", err)
	}
	return n, nil
}

// CommandDelivery допускает повторно доставленные команды без идентификатора.
// Для загрузок проверка выполняется отдельно, в сценарии приёма.
type CommandDelivery struct{ events CommandEvents }

// NewCommandDelivery собирает сценарий допуска обычной команды VK.
func NewCommandDelivery(events CommandEvents) *CommandDelivery {
	return &CommandDelivery{events: events}
}

// Admit возвращает false для уже зарезервированной команды.
func (c *CommandDelivery) Admit(ctx context.Context, owner int64, eventID string) (bool, error) {
	if eventID == "" {
		return true, nil
	}
	ok, err := c.events.ClaimCommand(ctx, owner, eventID)
	if err != nil {
		return false, fmt.Errorf("claim command: %w", err)
	}
	return ok, nil
}
