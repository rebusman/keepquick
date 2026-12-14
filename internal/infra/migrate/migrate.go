// Package migrate применяет встроенные миграции схемы.
package migrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // драйвер pgx для database/sql
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"keepquick/migrations"
)

// Migration — состояние одной миграции схемы.
type Migration struct {
	Version   int64
	Applied   bool
	AppliedAt time.Time
}

// Error — безопасная ошибка миграции: код и версия без DSN и текста SQL.
type Error struct {
	Op      string
	Version int64
	Code    string
}

// blockingSessionLocker ждёт освобождения блокировки в пределах контекста, сохраняя сессионное
// освобождение goose.
type blockingSessionLocker struct {
	lock.SessionLocker
}

// SessionLock берёт advisory-блокировку, дожидаясь её освобождения в пределах контекста.
func (l blockingSessionLocker) SessionLock(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, lock.DefaultLockID); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	return nil
}

// Error возвращает безопасное описание без DSN и текста SQL.
func (e *Error) Error() string {
	return fmt.Sprintf("migrate %s: %s (version %d)", e.Op, e.Code, e.Version)
}

// Up применяет все недостающие миграции и возвращает достигнутую версию.
func Up(ctx context.Context, dsn string) (int64, error) {
	var version int64
	err := withProvider(dsn, "up", func(p *goose.Provider, _ *sql.DB) error {
		if _, upErr := p.Up(ctx); upErr != nil {
			//nolint:wrapcheck // сырая ошибка преобразуется в безопасный код в withProvider
			return upErr
		}
		v, verErr := p.GetDBVersion(ctx)
		version = v
		//nolint:wrapcheck // сырая ошибка преобразуется в безопасный код в withProvider
		return verErr
	})
	return version, err
}

// Down откатывает ровно одну последнюю миграцию и возвращает версию после отката.
func Down(ctx context.Context, dsn string) (int64, error) {
	var version int64
	err := withProvider(dsn, "down", func(p *goose.Provider, _ *sql.DB) error {
		if _, downErr := p.Down(ctx); downErr != nil {
			if errors.Is(downErr, goose.ErrNoNextVersion) {
				return &Error{Op: "down", Code: "no_applied_migrations"}
			}
			//nolint:wrapcheck // сырая ошибка преобразуется в безопасный код в withProvider
			return downErr
		}
		v, verErr := p.GetDBVersion(ctx)
		version = v
		//nolint:wrapcheck // сырая ошибка преобразуется в безопасный код в withProvider
		return verErr
	})
	return version, err
}

// Status возвращает список миграций с отметкой применённых и ничего не изменяет.
func Status(ctx context.Context, dsn string) ([]Migration, error) {
	var out []Migration
	err := withProvider(dsn, "status", func(p *goose.Provider, db *sql.DB) error {
		exists, existErr := versionTableExists(ctx, db)
		if existErr != nil {
			return existErr
		}
		if !exists {
			for _, src := range p.ListSources() {
				out = append(out, Migration{Version: src.Version})
			}
			return nil
		}
		items, statusErr := p.Status(ctx)
		if statusErr != nil {
			//nolint:wrapcheck // сырая ошибка преобразуется в безопасный код в withProvider
			return statusErr
		}
		out = make([]Migration, 0, len(items))
		for _, item := range items {
			out = append(out, Migration{
				Version:   item.Source.Version,
				Applied:   item.State == goose.StateApplied,
				AppliedAt: item.AppliedAt,
			})
		}
		return nil
	})
	return out, err
}

func withProvider(dsn, op string, fn func(*goose.Provider, *sql.DB) error) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return newError(op, 0, err)
	}
	defer func() { _ = db.Close() }()
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return newError(op, 0, err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS,
		goose.WithSessionLocker(blockingSessionLocker{SessionLocker: locker}))
	if err != nil {
		return newError(op, 0, err)
	}
	if fnErr := fn(provider, db); fnErr != nil {
		if safe, ok := errors.AsType[*Error](fnErr); ok {
			return safe
		}
		return newError(op, failedVersion(fnErr), fnErr)
	}
	return nil
}

func newError(op string, version int64, err error) error {
	code := "migration_failed"
	if errors.Is(err, context.DeadlineExceeded) {
		code = "migration_timeout"
	}
	return &Error{Op: op, Version: version, Code: code}
}

// versionTableExists проверяет наличие таблицы версий goose без её создания.
func versionTableExists(ctx context.Context, db *sql.DB) (bool, error) {
	var name sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('goose_db_version')`).Scan(&name); err != nil {
		return false, fmt.Errorf("check version table: %w", err)
	}
	return name.Valid, nil
}

func failedVersion(err error) int64 {
	var partial *goose.PartialError
	if errors.As(err, &partial) && partial.Failed != nil && partial.Failed.Source != nil {
		return partial.Failed.Source.Version
	}
	return 0
}
