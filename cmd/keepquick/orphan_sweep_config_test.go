package main

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunRejectsMinAgeBelowUploadBudget(t *testing.T) {
	t.Setenv("TELEGRAM_ENABLED", "true")
	t.Setenv("TELEGRAM_TOKEN", "token")
	t.Setenv("DATABASE_URL", "postgres://u:p@127.0.0.1:1/db?sslmode=disable")
	t.Setenv("DOWNLOAD_TIMEOUT", "1m")
	t.Setenv("COMMAND_TIMEOUT", "10s")
	t.Setenv("ORPHAN_FILE_MIN_AGE", "30s")
	logs := &strings.Builder{}

	err := runApp(t.Context(), slog.New(slog.NewJSONHandler(logs, nil)), logs)

	require.Error(t, err)
	require.Equal(t, "ORPHAN_FILE_MIN_AGE", configParameter(err))
}
