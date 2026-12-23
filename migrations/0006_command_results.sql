-- +goose Up
-- Ответ команды хранится вместе с event_id: повторная доставка не выполняет команду заново.
ALTER TABLE processed_events
    ADD COLUMN response jsonb,
    ADD COLUMN claimed_at timestamptz NOT NULL DEFAULT now();

-- +goose Down
ALTER TABLE processed_events
    DROP COLUMN claimed_at,
    DROP COLUMN response;
