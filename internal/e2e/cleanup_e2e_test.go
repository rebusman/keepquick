//go:build integration

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"keepquick/internal/adapter/command"
	"keepquick/internal/adapter/filestore"
	"keepquick/internal/adapter/postgres"
	"keepquick/internal/adapter/worker"
	"keepquick/internal/domain"
	"keepquick/internal/infra/system"
	"keepquick/internal/usecase"
)

func cleanupUseCase(pool *pgxpool.Pool, files usecase.FileStore) *usecase.Cleanup {
	return usecase.NewCleanup(postgres.NewCleanupRepository(pool), files, postgres.NewTxManager(pool),
		system.Clock{}, usecase.CleanupOptions{
			Lease: 2 * time.Second, Timeout: time.Second, RetryInterval: 50 * time.Millisecond,
		})
}

func runCleanupWorker(t *testing.T, uc *usecase.Cleanup) {
	t.Helper()
	w := worker.NewCleanupWorker(uc, worker.CleanupOptions{PollInterval: 20 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestCleanupCompletesAfterRestart(t *testing.T) {
	pool := startMigratedPool(t)
	dir := t.TempDir()
	files := filestore.NewLocalFileStore(dir)
	tx := postgres.NewTxManager(pool)
	var owner int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'cleanup-restart') RETURNING id`).Scan(&owner))
	require.NoError(t, files.Save(t.Context(), "restart-key", strings.NewReader("recording")))
	var meetingID int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'restart-key', 'audio/ogg', 9)
		 RETURNING id`, owner).Scan(&meetingID))

	require.NoError(t, usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx).
		DeleteMeeting(t.Context(), owner, meetingID))
	_, err := os.Stat(filepath.Join(dir, "restart-key"))
	require.NoError(t, err, "файл сохраняется до запуска очистки")

	runCleanupWorker(t, cleanupUseCase(pool, filestore.NewLocalFileStore(dir)))
	require.Eventually(t, func() bool {
		var n int
		if queryErr := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).Scan(&n); queryErr != nil {
			return false
		}
		_, statErr := os.Stat(filepath.Join(dir, "restart-key"))
		return n == 0 && errors.Is(statErr, fs.ErrNotExist)
	}, 10*time.Second, 20*time.Millisecond, "задание не подобрано после перезапуска")
}

// failingFileStore имитирует недоступность файлового хранилища до восстановления доступа.
type failingFileStore struct {
	inner *filestore.LocalFileStore
	fail  atomic.Bool
}

func (f *failingFileStore) Save(ctx context.Context, key string, stream io.Reader) error {
	return f.inner.Save(ctx, key, stream)
}

func (f *failingFileStore) Delete(ctx context.Context, key string) error {
	if f.fail.Load() {
		return errors.New("storage unavailable")
	}
	return f.inner.Delete(ctx, key)
}

func TestCleanupRetriesAfterDeleteError(t *testing.T) {
	pool := startMigratedPool(t)
	dir := t.TempDir()
	inner := filestore.NewLocalFileStore(dir)
	files := &failingFileStore{inner: inner}
	files.fail.Store(true)
	tx := postgres.NewTxManager(pool)
	var owner int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'cleanup-retry') RETURNING id`).Scan(&owner))
	require.NoError(t, inner.Save(t.Context(), "retry-key", strings.NewReader("recording")))
	var meetingID int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'retry-key', 'audio/ogg', 9)
		 RETURNING id`, owner).Scan(&meetingID))
	require.NoError(t, usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx).
		DeleteMeeting(t.Context(), owner, meetingID))

	runCleanupWorker(t, cleanupUseCase(pool, files))

	require.Eventually(t, func() bool {
		var n int
		var lockedUntil *time.Time
		if queryErr := pool.QueryRow(context.Background(),
			`SELECT count(*), max(locked_until) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).
			Scan(&n, &lockedUntil); queryErr != nil {
			return false
		}
		return n == 1 && lockedUntil == nil
	}, 10*time.Second, 20*time.Millisecond, "задание не перенесено после ошибки удаления")
	_, err := os.Stat(filepath.Join(dir, "retry-key"))
	require.NoError(t, err, "файл сохраняется при ошибке удаления")

	files.fail.Store(false)
	require.Eventually(t, func() bool {
		var n int
		if queryErr := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).Scan(&n); queryErr != nil {
			return false
		}
		_, statErr := os.Stat(filepath.Join(dir, "retry-key"))
		return n == 0 && errors.Is(statErr, fs.ErrNotExist)
	}, 10*time.Second, 20*time.Millisecond, "очистка не завершилась после восстановления доступа")
}

// crashAfterDeleteStore удаляет файл и сообщает об ошибке до подтверждения — сбой между вызовом и коммитом.
type crashAfterDeleteStore struct {
	inner   *filestore.LocalFileStore
	crashed atomic.Bool
}

func (c *crashAfterDeleteStore) Save(ctx context.Context, key string, stream io.Reader) error {
	return c.inner.Save(ctx, key, stream)
}

func (c *crashAfterDeleteStore) Delete(ctx context.Context, key string) error {
	if err := c.inner.Delete(ctx, key); err != nil {
		return err
	}
	if !c.crashed.Swap(true) {
		return errors.New("connection reset after delete")
	}
	return nil
}

func TestCleanupFailureBetweenDeleteAndConfirm(t *testing.T) {
	pool := startMigratedPool(t)
	dir := t.TempDir()
	inner := filestore.NewLocalFileStore(dir)
	files := &crashAfterDeleteStore{inner: inner}
	tx := postgres.NewTxManager(pool)
	var owner int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO users (platform, external_id) VALUES ('telegram', 'cleanup-crash') RETURNING id`).Scan(&owner))
	require.NoError(t, inner.Save(t.Context(), "crash-key", strings.NewReader("recording")))
	var meetingID int64
	require.NoError(t, pool.QueryRow(t.Context(),
		`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'crash-key', 'audio/ogg', 9)
		 RETURNING id`, owner).Scan(&meetingID))
	require.NoError(t, usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool), tx).
		DeleteMeeting(t.Context(), owner, meetingID))

	runCleanupWorker(t, cleanupUseCase(pool, files))

	require.Eventually(t, func() bool {
		var n int
		if queryErr := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).Scan(&n); queryErr != nil {
			return false
		}
		_, statErr := os.Stat(filepath.Join(dir, "crash-key"))
		return n == 0 && errors.Is(statErr, fs.ErrNotExist) && files.crashed.Load()
	}, 10*time.Second, 20*time.Millisecond, "сбой между удалением и подтверждением не завершён повтором")
}

// scriptedCommitTx воспроизводит неопределённый исход коммита с фактическим успехом или откатом.
type scriptedCommitTx struct {
	inner   *postgres.TxManager
	applied bool
}

func (s scriptedCommitTx) WithinTx(ctx context.Context, fn func(context.Context) error) error {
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

func TestCleanupUncertainCommitCommandResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		applied bool
	}{
		{"коммит состоялся", true},
		{"транзакция откатилась", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := startMigratedPool(t)
			dir := t.TempDir()
			files := filestore.NewLocalFileStore(dir)
			users := usecase.NewUserUseCase(postgres.NewUserRepository(pool), nil)
			user, err := users.RegisterUser(t.Context(), domain.PlatformTelegram, "cleanup-uncertain")
			require.NoError(t, err)
			require.NoError(t, files.Save(t.Context(), "uncertain-key", strings.NewReader("recording")))
			var meetingID int64
			require.NoError(t, pool.QueryRow(t.Context(),
				`INSERT INTO meetings (user_id, file_key, mime, size_bytes) VALUES ($1, 'uncertain-key', 'audio/ogg', 9)
				 RETURNING id`, user.ID).Scan(&meetingID))

			manager := botManager{delete: usecase.NewDeleteMeeting(postgres.NewMeetingRepository(pool),
				scriptedCommitTx{inner: postgres.NewTxManager(pool), applied: tc.applied})}
			h := command.New(users, nil, nil, nil, nil, manager, command.Options{})
			reply := h.Handle(t.Context(), command.Request{
				Platform: domain.PlatformTelegram, ExternalID: "cleanup-uncertain",
				Text: fmt.Sprintf("delete %d", meetingID),
			})
			require.Equal(t, []string{fmt.Sprintf(
				"Не удалось подтвердить удаление встречи #%d. Проверьте её наличие командой list", meetingID)},
				reply.Parts)

			runCleanupWorker(t, cleanupUseCase(pool, files))
			if tc.applied {
				require.Eventually(t, func() bool {
					var n int
					if queryErr := pool.QueryRow(
						context.Background(),
						`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`,
						meetingID,
					).Scan(&n); queryErr != nil {
						return false
					}
					_, statErr := os.Stat(filepath.Join(dir, "uncertain-key"))
					return n == 0 && errors.Is(statErr, fs.ErrNotExist)
				}, 10*time.Second, 20*time.Millisecond, "очистка не выполнена при состоявшемся коммите")
				return
			}
			require.Never(t, func() bool {
				_, statErr := os.Stat(filepath.Join(dir, "uncertain-key"))
				return errors.Is(statErr, fs.ErrNotExist)
			}, 300*time.Millisecond, 20*time.Millisecond, "файл удалён при откате удаления")
			var meetings, jobs int
			require.NoError(t, pool.QueryRow(t.Context(),
				`SELECT count(*) FROM meetings WHERE id = $1`, meetingID).Scan(&meetings))
			require.NoError(t, pool.QueryRow(t.Context(),
				`SELECT count(*) FROM file_cleanup_jobs WHERE meeting_id = $1`, meetingID).Scan(&jobs))
			require.Equal(t, 1, meetings)
			require.Zero(t, jobs)
		})
	}
}
