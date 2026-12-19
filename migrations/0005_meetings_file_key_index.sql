-- +goose Up
CREATE INDEX meetings_file_key_idx ON meetings (file_key);

-- +goose Down
DROP INDEX meetings_file_key_idx;
