-- +goose Up
CREATE TYPE job_status AS ENUM
    ('created', 'processing', 'transcribed', 'summarized', 'completed', 'failed');

CREATE TABLE users (
    id          bigserial PRIMARY KEY,
    platform    text        NOT NULL CHECK (platform IN ('telegram', 'vk')),
    external_id text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (platform, external_id)
);

CREATE TABLE meetings (
    id              bigserial PRIMARY KEY,
    user_id         bigint      NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title           text,
    file_key        text        NOT NULL,
    source_name     text        NOT NULL DEFAULT '',
    mime            text        NOT NULL,
    size_bytes      bigint      NOT NULL CHECK (size_bytes >= 0),
    source_event_id text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (user_id, source_event_id)
);
CREATE INDEX meetings_user_created_idx ON meetings (user_id, created_at DESC, id DESC);

CREATE TABLE jobs (
    id                  bigserial PRIMARY KEY,
    meeting_id          bigint      NOT NULL UNIQUE REFERENCES meetings(id) ON DELETE CASCADE,
    status              job_status  NOT NULL DEFAULT 'created',
    claim_id            bigint      NOT NULL DEFAULT 0,
    attempts            int         NOT NULL DEFAULT 0,
    speech_operation_id text,
    speech_deadline_at  timestamptz,
    error_code          text,
    error_message       text,
    next_run_at         timestamptz NOT NULL DEFAULT now(),
    locked_until        timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT jobs_active_lease CHECK ((status IN ('processing', 'transcribed', 'summarized')) = (locked_until IS NOT NULL)),
    CONSTRAINT jobs_speech_op_pair CHECK ((speech_operation_id IS NULL) = (speech_deadline_at IS NULL))
);
CREATE INDEX jobs_ready_idx  ON jobs (next_run_at) WHERE status = 'created';
CREATE INDEX jobs_leased_idx ON jobs (locked_until) WHERE status IN ('processing', 'transcribed', 'summarized');
CREATE INDEX jobs_status_idx ON jobs (status);

CREATE TABLE job_status_history (
    id          bigserial PRIMARY KEY,
    job_id      bigint      NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    from_status job_status,
    to_status   job_status  NOT NULL,
    error_code  text,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX job_status_history_job_idx ON job_status_history (job_id, created_at);

CREATE TABLE transcripts (
    meeting_id bigint PRIMARY KEY REFERENCES meetings(id) ON DELETE CASCADE,
    text       text NOT NULL,
    language   text,
    provider   text NOT NULL,
    model      text,
    tsv        tsvector GENERATED ALWAYS AS (to_tsvector('russian', text)) STORED,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX transcripts_tsv_idx ON transcripts USING gin (tsv);

CREATE TABLE summaries (
    meeting_id     bigint PRIMARY KEY REFERENCES meetings(id) ON DELETE CASCADE,
    title          text,
    text           text  NOT NULL,
    details        jsonb NOT NULL DEFAULT '{}',
    provider       text  NOT NULL,
    model          text,
    prompt_version text,
    tsv            tsvector GENERATED ALWAYS AS
                   (to_tsvector('russian', coalesce(title, '') || ' ' || text)) STORED,
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX summaries_tsv_idx ON summaries USING gin (tsv);

CREATE TABLE chat_messages (
    id         bigserial PRIMARY KEY,
    user_id    bigint NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    meeting_id bigint REFERENCES meetings(id) ON DELETE CASCADE,
    question   text   NOT NULL,
    answer     text   NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX chat_messages_user_idx ON chat_messages (user_id, created_at DESC);

-- +goose Down
DROP TABLE chat_messages, summaries, transcripts, job_status_history, jobs, meetings, users;
DROP TYPE job_status;