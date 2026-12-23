-- +goose Up
ALTER TABLE jobs ADD COLUMN recovery_returns bigint NOT NULL DEFAULT 0 CHECK (recovery_returns >= 0);

-- +goose Down
ALTER TABLE jobs DROP COLUMN recovery_returns;
