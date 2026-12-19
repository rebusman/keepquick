//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/postgres"
	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

func insertKeyedMeeting(t *testing.T, pool *pgxpool.Pool, owner int64, fileKey string) int64 {
	t.Helper()
	var id int64
	err := pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, $2, 'audio/ogg', 0) RETURNING id`,
		owner, fileKey).Scan(&id)
	require.NoError(t, err)
	return id
}

func newDeleteUseCase(pool *pgxpool.Pool, tx usecase.TxManager) *usecase.DeleteMeeting {
	return usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx)
}

func TestDeleteMeetingCascadeAndCleanupJob(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "delete-owner")
	other := insertUser(t, pool, "telegram", "delete-other")
	meetingA := insertKeyedMeeting(t, pool, owner, "audio-a")
	meetingB := insertKeyedMeeting(t, pool, owner, "audio-b")
	meetingOther := insertKeyedMeeting(t, pool, other, "audio-other")
	jobA := insertJob(t, pool, meetingA)
	jobB := insertJob(t, pool, meetingB)
	insertHistory(t, pool, jobA)
	insertHistory(t, pool, jobB)
	insertTranscript(t, pool, meetingA, "транскрипция A")
	insertTranscript(t, pool, meetingB, "транскрипция B")
	insertSummary(t, pool, meetingA, "выжимка A")
	insertChat(t, pool, owner, &meetingA, "вопрос по A")
	insertChat(t, pool, owner, &meetingB, "вопрос по B")
	insertChat(t, pool, owner, nil, "общий вопрос")
	insertChat(t, pool, other, &meetingOther, "чужой вопрос")

	uc := newDeleteUseCase(pool, postgres.NewTxManager(pool))
	require.NoError(t, uc.DeleteMeeting(ctx, owner, meetingA))

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM job_status_history WHERE job_id = $1`, jobA, 0)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM summaries WHERE meeting_id = $1`, meetingA, 0)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE meeting_id = $1`, meetingA, 0)

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE meeting_id = $1`, meetingB, 1)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE user_id = $1 AND meeting_id IS NULL`, owner, 1)
	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingOther, 1)
	requireCount(t, pool, `SELECT count(*) FROM chat_messages WHERE user_id = $1`, other, 1)

	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs`, nil, 1)
	var savedMeetingID int64
	var savedKey string
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT meeting_id, file_key FROM file_cleanup_jobs`).Scan(&savedMeetingID, &savedKey))
	require.Equal(t, meetingA, savedMeetingID)
	require.Equal(t, "audio-a", savedKey)

	require.ErrorIs(t, uc.DeleteMeeting(ctx, owner, meetingA), domain.ErrNotFound)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingA, 1)
}

func TestDeleteMeetingOwnerScope(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "delete-scope-owner")
	other := insertUser(t, pool, "telegram", "delete-scope-other")
	meetingID := insertKeyedMeeting(t, pool, owner, "audio-scope")
	uc := newDeleteUseCase(pool, postgres.NewTxManager(pool))

	require.ErrorIs(t, uc.DeleteMeeting(ctx, other, meetingID), domain.ErrNotFound)
	require.ErrorIs(t, uc.DeleteMeeting(ctx, owner, meetingID+1000), domain.ErrNotFound)

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingID, 1)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs`, nil, 0)
}

func TestDeleteMeetingEnqueueFailureRollsBack(t *testing.T) {
	pool := startMigratedPool(t)
	ctx := t.Context()
	owner := insertUser(t, pool, "telegram", "delete-enqueue-owner")
	meetingID := insertKeyedMeeting(t, pool, owner, "dup-key")
	jobID := insertJob(t, pool, meetingID)
	insertTranscript(t, pool, meetingID, "транскрипция")
	_, err := pool.Exec(ctx, `INSERT INTO file_cleanup_jobs (meeting_id, file_key) VALUES (999, 'dup-key')`)
	require.NoError(t, err)

	uc := newDeleteUseCase(pool, postgres.NewTxManager(pool))
	err = uc.DeleteMeeting(ctx, owner, meetingID)
	requirePGError(t, err, sqlUniqueViolation)

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingID, 1)
	requireCount(t, pool, `SELECT count(*) FROM jobs WHERE id = $1`, jobID, 1)
	requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, 1)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs`, nil, 1)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID, 0)
}

// scriptedDeleteTx воспроизводит обе развязки неопределённого коммита:
// applied — коммит состоялся, но драйвер не подтвердил исход; иначе — подтверждённый откат.
type scriptedDeleteTx struct {
	inner   *postgres.TxManager
	applied bool
}

func (s scriptedDeleteTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	if s.applied {
		if err := s.inner.WithinTx(ctx, fn); err != nil {
			return err
		}
	} else {
		_ = s.inner.WithinTx(ctx, func(ctx context.Context) error {
			if err := fn(ctx); err != nil {
				return err
			}
			return errors.New("force rollback")
		})
	}
	return fmt.Errorf("%w: scripted driver outcome", usecase.ErrCommitUncertain)
}

func TestDeleteMeetingUncertainCommitOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		applied bool
	}{
		{"коммит состоялся", true},
		{"транзакция откатилась", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := startMigratedPool(t)
			ctx := t.Context()
			owner := insertUser(t, pool, "telegram", "delete-uncertain-owner")
			meetingID := insertKeyedMeeting(t, pool, owner, "audio-uncertain")
			jobID := insertJob(t, pool, meetingID)
			insertTranscript(t, pool, meetingID, "транскрипция")

			uc := newDeleteUseCase(pool, scriptedDeleteTx{inner: postgres.NewTxManager(pool), applied: tc.applied})
			err := uc.DeleteMeeting(ctx, owner, meetingID)
			require.ErrorIs(t, err, usecase.ErrCommitUncertain)

			wantMeeting, wantJob := 0, 1
			if !tc.applied {
				wantMeeting, wantJob = 1, 0
			}
			requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingID, wantMeeting)
			requireCount(t, pool, `SELECT count(*) FROM jobs WHERE id = $1`, jobID, wantMeeting)
			requireCount(t, pool, `SELECT count(*) FROM transcripts WHERE meeting_id = $1`, meetingID, wantMeeting)
			requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID, wantJob)
		})
	}
}

// cancelAfterCommitTx отменяет запрос после подтверждённого коммита.
type cancelAfterCommitTx struct {
	inner  *postgres.TxManager
	cancel context.CancelFunc
}

func (c cancelAfterCommitTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	err := c.inner.WithinTx(ctx, fn)
	c.cancel()
	return err
}

func TestDeleteMeetingCancelAfterCommit(t *testing.T) {
	pool := startMigratedPool(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	owner := insertUser(t, pool, "telegram", "delete-cancel-owner")
	meetingID := insertKeyedMeeting(t, pool, owner, "audio-cancel")

	uc := newDeleteUseCase(pool, cancelAfterCommitTx{inner: postgres.NewTxManager(pool), cancel: cancel})
	require.NoError(t, uc.DeleteMeeting(ctx, owner, meetingID))
	require.ErrorIs(t, ctx.Err(), context.Canceled)

	requireCount(t, pool, `SELECT count(*) FROM meetings WHERE id = $1`, meetingID, 0)
	requireCount(t, pool, `SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID, 1)
}
