-- +goose Up
CREATE TABLE file_cleanup_jobs (
    id           bigserial PRIMARY KEY,
    meeting_id   bigint      NOT NULL,
    file_key     text        NOT NULL UNIQUE,
    next_run_at  timestamptz NOT NULL DEFAULT now(),
    claim_id     bigint      NOT NULL DEFAULT 0,
    locked_until timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX file_cleanup_jobs_ready_idx ON file_cleanup_jobs (next_run_at);

-- +goose Down
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM file_cleanup_jobs) THEN
        RAISE EXCEPTION 'file_cleanup_jobs is not empty: finish audio cleanup before rolling back';
    END IF;
END
$$;
-- +goose StatementEnd
DROP TABLE file_cleanup_jobs;
