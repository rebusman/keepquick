//go:build integration

package postgres_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

const (
	migrationsDir = "../../../migrations"

	sqlUniqueViolation = "23505"
	sqlCheckViolation  = "23514"
	sqlFKViolation     = "23503"

	appTableCount = 9
	leaseTTL      = 2 * time.Minute
	speechWaitTTL = time.Hour

	appTablesList = `'users', 'meetings', 'jobs', 'job_status_history', 'transcripts', 'summaries', 'chat_messages', 'file_cleanup_jobs', 'processed_events'`
)

func TestMigrationLifecycle(t *testing.T) {
	connStr := startServer(t)
	db := openSQL(t, connStr)
	require.NoError(t, goose.SetDialect("postgres"))

	require.NoError(t, goose.Up(db, migrationsDir))
	requireAppTables(t, db, appTableCount)

	require.NoError(t, goose.DownTo(db, migrationsDir, 0))
	requireAppTables(t, db, 0)
	requireJobStatusType(t, db, 0)

	require.NoError(t, goose.Up(db, migrationsDir))
	requireAppTables(t, db, appTableCount)
	requireIndexes(t, db)
	requireRussianSearchVector(t, db)
}

func TestUniqueIdentities(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()

	insertUser(t, pool, "telegram", "dup-account")
	_, err := pool.Exec(ctx, `INSERT INTO users (platform, external_id) VALUES ('telegram', 'dup-account')`)
	requirePGError(t, err, sqlUniqueViolation)
	insertUser(t, pool, "vk", "dup-account")

	owner := insertUser(t, pool, "telegram", "owner")
	other := insertUser(t, pool, "telegram", "other-owner")

	insertMeeting(t, pool, owner, new("evt-1"))
	_, err = pool.Exec(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes, source_event_id)
		 VALUES ($1, 'dup-file', 'audio/ogg', 0, 'evt-1')`, owner)
	requirePGError(t, err, sqlUniqueViolation)
	insertMeeting(t, pool, other, new("evt-1"))

	insertMeeting(t, pool, owner, nil)
	insertMeeting(t, pool, owner, nil)
}

func TestSingleJobAndResultRows(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()

	owner := insertUser(t, pool, "telegram", "single-result-owner")
	meetingID := insertMeeting(t, pool, owner, nil)

	insertJob(t, pool, meetingID)
	_, err := pool.Exec(ctx, `INSERT INTO jobs (meeting_id) VALUES ($1)`, meetingID)
	requirePGError(t, err, sqlUniqueViolation)

	insertTranscript(t, pool, meetingID, "первая транскрипция")
	_, err = pool.Exec(ctx,
		`INSERT INTO transcripts (meeting_id, text, provider) VALUES ($1, 'вторая транскрипция', 'mock')`, meetingID)
	requirePGError(t, err, sqlUniqueViolation)

	insertSummary(t, pool, meetingID, "первая выжимка")
	_, err = pool.Exec(ctx,
		`INSERT INTO summaries (meeting_id, text, provider) VALUES ($1, 'вторая выжимка', 'mock')`, meetingID)
	requirePGError(t, err, sqlUniqueViolation)
}

func TestJobStateConstraints(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()

	owner := insertUser(t, pool, "telegram", "state-owner")
	meetingID := insertMeeting(t, pool, owner, nil)
	jobID := insertJob(t, pool, meetingID)

	var status string
	var claimID int64
	var attempts int
	var lockedUntil *time.Time
	err := pool.QueryRow(ctx,
		`SELECT status, claim_id, attempts, locked_until FROM jobs WHERE id = $1`, jobID).
		Scan(&status, &claimID, &attempts, &lockedUntil)
	require.NoError(t, err)
	require.Equal(t, "created", status)
	require.Equal(t, int64(0), claimID)
	require.Equal(t, 0, attempts)
	require.Nil(t, lockedUntil)

	lease := time.Now().Add(leaseTTL)
	leaseCases := []struct {
		name     string
		status   string
		lease    *time.Time
		wantCode string
	}{
		{"processing without lease", "processing", nil, sqlCheckViolation},
		{"processing with lease", "processing", &lease, ""},
		{"transcribed without lease", "transcribed", nil, sqlCheckViolation},
		{"transcribed with lease", "transcribed", &lease, ""},
		{"summarized without lease", "summarized", nil, sqlCheckViolation},
		{"summarized with lease", "summarized", &lease, ""},
		{"created with lease", "created", &lease, sqlCheckViolation},
		{"created without lease", "created", nil, ""},
		{"failed with lease", "failed", &lease, sqlCheckViolation},
		{"failed without lease", "failed", nil, ""},
		{"completed with lease", "completed", &lease, sqlCheckViolation},
		{"completed without lease", "completed", nil, ""},
	}
	for _, tc := range leaseCases {
		t.Run(tc.name, func(t *testing.T) {
			_, execErr := pool.Exec(ctx,
				`UPDATE jobs SET status = $1, locked_until = $2 WHERE id = $3`, tc.status, tc.lease, jobID)
			if tc.wantCode == "" {
				require.NoError(t, execErr)
				return
			}
			requirePGError(t, execErr, tc.wantCode)
		})
	}

	deadline := time.Now().Add(speechWaitTTL)
	pairCases := []struct {
		name     string
		opID     *string
		deadline *time.Time
		wantCode string
	}{
		{"only operation id", new("op-1"), nil, sqlCheckViolation},
		{"only deadline", nil, &deadline, sqlCheckViolation},
		{"both set", new("op-1"), &deadline, ""},
		{"both null", nil, nil, ""},
	}
	for _, tc := range pairCases {
		t.Run(tc.name, func(t *testing.T) {
			_, execErr := pool.Exec(ctx,
				`UPDATE jobs SET speech_operation_id = $1, speech_deadline_at = $2 WHERE id = $3`,
				tc.opID, tc.deadline, jobID)
			if tc.wantCode == "" {
				require.NoError(t, execErr)
				return
			}
			requirePGError(t, execErr, tc.wantCode)
		})
	}

	t.Run("insert with partial pair", func(t *testing.T) {
		//nolint:contextcheck // тестовый helper использует t.Context().
		otherMeeting := insertMeeting(t, pool, owner, nil)
		_, execErr := pool.Exec(ctx,
			`INSERT INTO jobs (meeting_id, speech_operation_id) VALUES ($1, 'op-partial')`, otherMeeting)
		requirePGError(t, execErr, sqlCheckViolation)
		_, execErr = pool.Exec(ctx,
			`INSERT INTO jobs (meeting_id, speech_deadline_at) VALUES ($1, $2)`, otherMeeting, deadline)
		requirePGError(t, execErr, sqlCheckViolation)
	})
}

func TestDeleteCascade(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()

	owner := insertUser(t, pool, "telegram", "cascade-owner")
	meetingA := insertMeeting(t, pool, owner, nil)
	meetingB := insertMeeting(t, pool, owner, nil)
	jobA := insertJob(t, pool, meetingA)
	jobB := insertJob(t, pool, meetingB)
	insertHistory(t, pool, jobA)
	insertHistory(t, pool, jobB)
	insertTranscript(t, pool, meetingA, "транскрипция A")
	insertTranscript(t, pool, meetingB, "транскрипция B")
	insertSummary(t, pool, meetingA, "выжимка A")
	insertSummary(t, pool, meetingB, "выжимка B")
	insertChat(t, pool, owner, &meetingA, "вопрос по A")
	insertChat(t, pool, owner, &meetingB, "вопрос по B")
	insertChat(t, pool, owner, nil, "общий вопрос")

	_, err := pool.Exec(ctx, `DELETE FROM meetings WHERE id = $1`, meetingA)
	require.NoError(t, err)

	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobA, 0)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE meeting_id = $1`, meetingA, 0)

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobB, 1)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE user_id = $1 AND meeting_id IS NULL`, owner, 1)
	requireCount(t, pool, `SELECT count(*) FROM users WHERE id = $1`, owner, 1)

	_, err = pool.Exec(ctx,
		`INSERT INTO transcripts (meeting_id, text, provider) VALUES ($1, 'поздняя запись', 'mock')`, meetingA)
	requirePGError(t, err, sqlFKViolation)
	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingA, 0)
}

func startServer(t *testing.T) string {
	t.Helper()
	container, err := tcpostgres.Run(t.Context(), "postgres:16-alpine",
		tcpostgres.WithDatabase("keepquick"),
		tcpostgres.WithUsername("keepquick"),
		tcpostgres.WithPassword("keepquick"),
		tcpostgres.BasicWaitStrategies(),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, testcontainers.TerminateContainer(container))
	})
	connStr, err := container.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)
	return connStr
}

func startMigratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	connStr := startServer(t)
	migrateUp(t, connStr)
	pool, err := pgxpool.New(t.Context(), connStr)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func migrateUp(t *testing.T, connStr string) {
	t.Helper()
	db := openSQL(t, connStr)
	require.NoError(t, goose.SetDialect("postgres"))
	require.NoError(t, goose.Up(db, migrationsDir))
}

func openSQL(t *testing.T, connStr string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func requireAppTables(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	var got int
	err := db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename IN (`+appTablesList+`)`).Scan(&got)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func requireJobStatusType(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	var got int
	err := db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_type WHERE typname IN ('job_status', '_job_status')`).Scan(&got)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func requireIndexes(t *testing.T, db *sql.DB) {
	t.Helper()
	expected := []struct {
		name     string
		am       string
		cols     string
		statuses []string
	}{
		{name: "meetings_user_created_idx", am: "btree", cols: "(user_id, created_at DESC, id DESC)"},
		{name: "jobs_ready_idx", am: "btree", cols: "(next_run_at)", statuses: []string{"'created'"}},
		{
			name:     "jobs_leased_idx",
			am:       "btree",
			cols:     "(locked_until)",
			statuses: []string{"'processing'", "'transcribed'", "'summarized'"},
		},
		{name: "jobs_status_idx", am: "btree", cols: "(status)"},
		{name: "job_status_history_job_idx", am: "btree", cols: "(job_id, created_at)"},
		{name: "transcripts_tsv_idx", am: "gin", cols: "(tsv)"},
		{name: "summaries_tsv_idx", am: "gin", cols: "(tsv)"},
		{name: "chat_messages_user_idx", am: "btree", cols: "(user_id, created_at DESC)"},
		{name: "file_cleanup_jobs_ready_idx", am: "btree", cols: "(next_run_at)"},
		{name: "processed_events_created_idx", am: "btree", cols: "(created_at)"},
	}
	for _, e := range expected {
		var gotAM, indexDef, predicate string
		err := db.QueryRowContext(t.Context(),
			`SELECT am.amname, pg_get_indexdef(i.oid), coalesce(pg_get_expr(ix.indpred, ix.indrelid), '')
			 FROM pg_index ix
			 JOIN pg_class i ON i.oid = ix.indexrelid
			 JOIN pg_am am ON am.oid = i.relam
			 WHERE i.relname = $1`, e.name).Scan(&gotAM, &indexDef, &predicate)
		require.NoError(t, err, e.name)
		require.Equal(t, e.am, gotAM, e.name)
		require.Contains(t, indexDef, e.cols, e.name)
		if len(e.statuses) == 0 {
			require.Empty(t, predicate, e.name)
			continue
		}
		for _, lit := range e.statuses {
			require.Contains(t, predicate, lit, e.name)
		}
	}
}

func requireRussianSearchVector(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := t.Context()
	var owner int64
	err := db.QueryRowContext(ctx,
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'fts-owner') RETURNING id`).Scan(&owner)
	require.NoError(t, err)
	var meetingID int64
	err = db.QueryRowContext(ctx,
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'fts-file', 'audio/ogg', 0)
		 RETURNING id`, owner).Scan(&meetingID)
	require.NoError(t, err)
	_, err = db.ExecContext(
		ctx,
		`INSERT INTO transcripts (meeting_id, text, provider) VALUES ($1, 'К релизу готовим отчёт и план выката', 'mock')`,
		meetingID,
	)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx,
		`INSERT INTO summaries (meeting_id, title, text, provider)
		 VALUES ($1, 'Итоги встречи', 'Отчёт к релизу готов не полностью', 'mock')`, meetingID)
	require.NoError(t, err)
	for _, table := range []string{"transcripts", "summaries"} {
		var found bool
		err = db.QueryRowContext(ctx,
			`SELECT tsv @@ websearch_to_tsquery('russian', 'релиз') FROM `+table+` WHERE meeting_id = $1`,
			meetingID).Scan(&found)
		require.NoError(t, err, table)
		require.True(t, found, table)
	}
}

func requirePGError(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, code, pgErr.Code)
}

func requireCount(t *testing.T, pool *pgxpool.Pool, query string, arg any, want int) {
	t.Helper()
	var got int
	var err error
	if arg == nil {
		err = pool.QueryRow(t.Context(), query).Scan(&got)
	} else {
		err = pool.QueryRow(t.Context(), query, arg).Scan(&got)
	}
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func insertUser(t *testing.T, pool *pgxpool.Pool, platform, externalID string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO users (platform, external_id) VALUES ($1, $2) RETURNING id`, platform, externalID).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertMeeting(t *testing.T, pool *pgxpool.Pool, owner int64, eventID *string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes, source_event_id)
		 VALUES ($1, 'file-key', 'audio/ogg', 0, $2) RETURNING id`, owner, eventID).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertJob(t *testing.T, pool *pgxpool.Pool, meetingID int64) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO jobs (meeting_id) VALUES ($1) RETURNING id`, meetingID).Scan(&id)
	require.NoError(t, err)
	return id
}

func insertHistory(t *testing.T, pool *pgxpool.Pool, jobID int64) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`INSERT INTO job_status_history (job_id, to_status) VALUES ($1, 'created')`, jobID)
	require.NoError(t, err)
}

func insertTranscript(t *testing.T, pool *pgxpool.Pool, meetingID int64, text string) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`INSERT INTO transcripts (meeting_id, text, provider) VALUES ($1, $2, 'mock')`, meetingID, text)
	require.NoError(t, err)
}

func insertSummary(t *testing.T, pool *pgxpool.Pool, meetingID int64, text string) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`INSERT INTO summaries (meeting_id, text, provider) VALUES ($1, $2, 'mock')`, meetingID, text)
	require.NoError(t, err)
}

func insertChat(t *testing.T, pool *pgxpool.Pool, owner int64, meetingID *int64, question string) {
	t.Helper()
	_, err := pool.Exec(t.Context(),
		`INSERT INTO chat_messages (user_id, meeting_id, question, answer) VALUES ($1, $2, $3, 'ответ')`,
		owner, meetingID, question)
	require.NoError(t, err)
}
