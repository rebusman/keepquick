package main

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
)

func TestMigrateActionParsing(t *testing.T) {
	for _, test := range []struct {
		name    string
		args    []string
		want    string
		wantErr string
	}{
		{name: "up", args: []string{"up"}, want: "up"},
		{name: "down", args: []string{"down"}, want: "down"},
		{name: "status", args: []string{"status"}, want: "status"},
		{name: "missing action", args: nil, wantErr: "usage: keepquick migrate up|down|status"},
		{name: "unknown action", args: []string{"bogus"}, wantErr: "usage: keepquick migrate up|down|status"},
		{name: "extra arguments", args: []string{"up", "extra"}, wantErr: "usage: keepquick migrate up|down|status"},
	} {
		t.Run(test.name, func(t *testing.T) {
			action, err := parseMigrateAction(test.args)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, action)
		})
	}
}

func TestMigrateUnknownActionDoesNotReadConfig(t *testing.T) {
	var out bytes.Buffer
	lookup := func(string) (string, bool) {
		t.Fatal("migrate with unknown action must not read configuration or touch the database")
		return "", false
	}
	err := runMigrate(t.Context(), slog.New(slog.DiscardHandler), []string{"bogus"}, lookup, &out)
	require.ErrorContains(t, err, "usage: keepquick migrate up|down|status")
	require.Contains(t, out.String(), "usage: keepquick migrate up|down|status")
}

func TestMigrateDatabaseConfig(t *testing.T) {
	for _, test := range []struct {
		name string
		env  map[string]string
	}{
		{name: "missing url", env: map[string]string{}},
		{name: "empty url", env: map[string]string{"DATABASE_URL": ""}},
		{name: "malformed url", env: map[string]string{"DATABASE_URL": "postgres://[invalid"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var out bytes.Buffer
			lookup := func(key string) (string, bool) { v, ok := test.env[key]; return v, ok }
			err := runMigrate(t.Context(), slog.New(slog.DiscardHandler), []string{"up"}, lookup, &out)
			validation, ok := errors.AsType[*config.ValidationError](err)
			require.True(t, ok)
			require.Equal(t, "DATABASE_URL", validation.Key)
			require.Contains(t, out.String(), "DATABASE_URL")
		})
	}
}

func TestMigrateSafeErrorOutput(t *testing.T) {
	const password = "super-secret-password"
	env := map[string]string{
		"DATABASE_URL":     "postgres://keepquick:" + password + "@127.0.0.1:1/keepquick",
		"DB_QUERY_TIMEOUT": "2s",
	}
	lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }
	var out, logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	err := runMigrate(t.Context(), logger, []string{"up"}, lookup, &out)
	require.Error(t, err)
	require.NotContains(t, out.String(), password)
	require.NotContains(t, out.String(), "postgres://")
	require.NotContains(t, logs.String(), password)
	require.NotContains(t, logs.String(), "postgres://")
	require.Contains(t, logs.String(), `"error_code":"migration_failed"`)
	require.Contains(t, logs.String(), `"component":"migrate"`)
}

func TestMigrateAppliesQueryTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			accepted <- conn
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case conn := <-accepted:
			_ = conn.Close()
		default:
		}
	})
	env := map[string]string{
		"DATABASE_URL":     "postgres://keepquick@" + listener.Addr().String() + "/keepquick",
		"DB_QUERY_TIMEOUT": "300ms",
	}
	lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }
	var out, logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	start := time.Now()
	err = runMigrate(t.Context(), logger, []string{"up"}, lookup, &out)
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Contains(t, logs.String(), `"error_code":"migration_timeout"`)
}
