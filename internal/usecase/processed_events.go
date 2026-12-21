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

const defaultCommandLease = 30 * time.Second

// CommandReply — сохранённый ответ команды VK для повторной доставки.
type CommandReply struct {
	Parts []string     `json:"parts,omitempty"`
	File  *CommandFile `json:"file,omitempty"`
}

// CommandFile — текстовый файл в ответе команды.
type CommandFile struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// CommandClaim — результат резервирования события команды.
// Admitted означает, что команду нужно выполнить; Reply задан для уже сохранённого ответа.
// ClaimedAt — версия текущего резервирования: Complete сохраняет ответ только для неё.
type CommandClaim struct {
	Admitted  bool
	Reply     *CommandReply
	ClaimedAt time.Time
}

// CommandDelivery выполняет обычную команду VK один раз на event_id и сохраняет ответ
// для повторной доставки. Для загрузок проверка выполняется отдельно, в сценарии приёма.
type CommandDelivery struct {
	events CommandEvents
	lease  time.Duration
}

// CommandDeliveryOption настраивает сценарий допуска команд.
type CommandDeliveryOption func(*CommandDelivery)

// WithCommandLease задаёт срок резервирования незавершённой команды до повторного выполнения.
func WithCommandLease(lease time.Duration) CommandDeliveryOption {
	return func(c *CommandDelivery) {
		if lease > 0 {
			c.lease = lease
		}
	}
}

// NewCommandDelivery собирает сценарий допуска обычной команды VK.
func NewCommandDelivery(events CommandEvents, opts ...CommandDeliveryOption) *CommandDelivery {
	delivery := &CommandDelivery{events: events, lease: defaultCommandLease}
	for _, opt := range opts {
		opt(delivery)
	}
	return delivery
}

// Begin резервирует событие команды или возвращает уже сохранённый ответ.
func (c *CommandDelivery) Begin(ctx context.Context, owner int64, eventID string) (CommandClaim, error) {
	if eventID == "" {
		return CommandClaim{Admitted: true}, nil
	}
	claim, err := c.events.ClaimCommand(ctx, owner, eventID, c.lease)
	if err != nil {
		return CommandClaim{}, fmt.Errorf("claim command: %w", err)
	}
	return claim, nil
}

// Complete сохраняет ответ выполненной команды для повторной доставки;
// claimedAt должен совпадать с версией резервирования из Begin.
func (c *CommandDelivery) Complete(
	ctx context.Context,
	owner int64,
	eventID string,
	claimedAt time.Time,
	reply CommandReply,
) error {
	if eventID == "" {
		return nil
	}
	if err := c.events.CompleteCommand(ctx, owner, eventID, claimedAt, reply); err != nil {
		return fmt.Errorf("complete command: %w", err)
	}
	return nil
}
