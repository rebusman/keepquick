package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"keepquick/internal/config"
	"keepquick/internal/infra/migrate"
)

// migrateOnStart применяет недостающие миграции до сборки сервисов.
func migrateOnStart(ctx context.Context, bots config.Bots, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, bots.DBTimeout)
	defer cancel()
	logger.DebugContext(ctx, "migration started",
		"component", "migrate", "action", "on-start", "timeout", bots.DBTimeout)
	version, err := migrate.Up(ctx, bots.DatabaseURL.Value())
	if err != nil {
		return logMigrateFailure(ctx, logger, "on-start", err)
	}
	logger.InfoContext(ctx, "migrate finished",
		"component", "migrate", "action", "on-start", "version", version)
	return nil
}

// runMigrate выполняет подкоманду migrate и печатает только безопасные сообщения.
func runMigrate(
	ctx context.Context,
	logger *slog.Logger,
	args []string,
	lookup func(string) (string, bool),
	out io.Writer,
) error {
	err := executeMigrate(ctx, logger, args, lookup, out)
	if err != nil {
		_, _ = fmt.Fprintln(out, err)
	}
	return err
}

func executeMigrate(
	ctx context.Context,
	logger *slog.Logger,
	args []string,
	lookup func(string) (string, bool),
	out io.Writer,
) error {
	action, err := parseMigrateAction(args)
	if err != nil {
		logger.ErrorContext(ctx, "invalid migrate command", "component", "migrate", "error_code", "migrate_usage")
		return err
	}
	db, err := config.LoadDatabaseFromLookup(lookup)
	if err != nil {
		logger.ErrorContext(
			ctx, "invalid database configuration",
			"component", "migrate", "error_code", "config_invalid", "parameter", configParameter(err),
		)
		return fmt.Errorf("load database configuration: %w", err)
	}
	if _, parseErr := pgxpool.ParseConfig(db.DatabaseURL.Value()); parseErr != nil {
		invalid := &config.ValidationError{Key: "DATABASE_URL", Message: "config: invalid DATABASE_URL"}
		logger.ErrorContext(
			ctx, "invalid database configuration",
			"component", "migrate", "error_code", "config_invalid", "parameter", invalid.Key,
		)
		return invalid
	}
	ctx, cancel := context.WithTimeout(ctx, db.DBTimeout)
	defer cancel()
	logger.DebugContext(ctx, "migration started",
		"component", "migrate", "action", action, "timeout", db.DBTimeout)
	switch action {
	case "up":
		version, upErr := migrate.Up(ctx, db.DatabaseURL.Value())
		return reportMigrateVersion(ctx, logger, out, "up", version, upErr)
	case "down":
		version, downErr := migrate.Down(ctx, db.DatabaseURL.Value())
		return reportMigrateVersion(ctx, logger, out, "down", version, downErr)
	case "status":
		items, statusErr := migrate.Status(ctx, db.DatabaseURL.Value())
		if statusErr != nil {
			return logMigrateFailure(ctx, logger, "status", statusErr)
		}
		for _, m := range items {
			state := "pending"
			if m.Applied {
				state = "applied"
			}
			if _, writeErr := fmt.Fprintf(out, "%d %s\n", m.Version, state); writeErr != nil {
				return fmt.Errorf("write migrate status: %w", writeErr)
			}
		}
		return nil
	}
	return nil
}

// parseMigrateAction разбирает действие подкоманды; неизвестное действие отклоняется без обращения к БД.
func parseMigrateAction(args []string) (string, error) {
	const usage = "usage: keepquick migrate up|down|status"
	if len(args) == 0 {
		return "", errors.New("missing migrate action; " + usage)
	}
	if len(args) != 1 {
		return "", errors.New("unexpected extra arguments; " + usage)
	}
	switch args[0] {
	case "up", "down", "status":
		return args[0], nil
	default:
		return "", fmt.Errorf("unknown migrate action %q; %s", args[0], usage)
	}
}

func reportMigrateVersion(
	ctx context.Context, logger *slog.Logger, out io.Writer, action string, version int64, err error,
) error {
	if err != nil {
		return logMigrateFailure(ctx, logger, action, err)
	}
	if _, writeErr := fmt.Fprintf(out, "schema version %d\n", version); writeErr != nil {
		return fmt.Errorf("write migrate result: %w", writeErr)
	}
	logger.InfoContext(ctx, "migrate finished", "component", "migrate", "action", action, "version", version)
	return nil
}

func logMigrateFailure(ctx context.Context, logger *slog.Logger, action string, err error) error {
	code, version := "migration_failed", int64(0)
	if migErr, ok := errors.AsType[*migrate.Error](err); ok {
		code, version = migErr.Code, migErr.Version
	}
	logger.ErrorContext(
		ctx, "migration failed",
		"component", "migrate", "action", action, "error_code", code, "version", version,
	)
	return err
}
