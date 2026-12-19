-- +goose Up
-- Запись переживает удаление встречи: meeting_id без внешнего ключа, как в file_cleanup_jobs.
CREATE TABLE processed_events (
    owner_id   bigint      NOT NULL,
    event_id   text        NOT NULL,
    meeting_id bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (owner_id, event_id)
);
CREATE INDEX processed_events_created_idx ON processed_events (created_at);

-- Заполнение из существующих встреч одним INSERT … SELECT: уже принятые события
INSERT INTO processed_events (owner_id, event_id, meeting_id, created_at)
SELECT m.user_id, m.source_event_id, m.id, m.created_at
FROM meetings m
WHERE m.source_event_id IS NOT NULL AND m.source_event_id <> '';

-- +goose Down
-- Откат удаляет только реестр: уникальный индекс встреч (user_id, source_event_id)
DROP TABLE processed_events;
