package config_test

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
)

func TestLoadDatabase(t *testing.T) {
	t.Run("defaults without tokens", func(t *testing.T) {
		db, err := config.LoadDatabaseFromLookup(lookupFrom(map[string]string{
			"DATABASE_URL": "postgres://example",
		}))
		require.NoError(t, err)
		require.Equal(t, "postgres://example", db.DatabaseURL.Value())
		require.Equal(t, 5*time.Second, db.DBTimeout)
	})
	t.Run("custom timeout", func(t *testing.T) {
		db, err := config.LoadDatabaseFromLookup(lookupFrom(map[string]string{
			"DATABASE_URL":     "postgres://example",
			"DB_QUERY_TIMEOUT": "2s",
		}))
		require.NoError(t, err)
		require.Equal(t, 2*time.Second, db.DBTimeout)
	})
	for _, test := range []struct {
		name string
		env  map[string]string
		key  string
	}{
		{name: "missing url", env: map[string]string{}, key: "DATABASE_URL"},
		{name: "empty url", env: map[string]string{"DATABASE_URL": ""}, key: "DATABASE_URL"},
		{name: "blank url", env: map[string]string{"DATABASE_URL": "  "}, key: "DATABASE_URL"},
		{
			name: "invalid timeout",
			env:  map[string]string{"DATABASE_URL": "postgres://example", "DB_QUERY_TIMEOUT": "abc"},
			key:  "DB_QUERY_TIMEOUT",
		},
		{
			name: "zero timeout",
			env:  map[string]string{"DATABASE_URL": "postgres://example", "DB_QUERY_TIMEOUT": "0s"},
			key:  "DB_QUERY_TIMEOUT",
		},
		{
			name: "empty timeout",
			env:  map[string]string{"DATABASE_URL": "postgres://example", "DB_QUERY_TIMEOUT": ""},
			key:  "DB_QUERY_TIMEOUT",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := config.LoadDatabaseFromLookup(lookupFrom(test.env))
			var validation *config.ValidationError
			require.ErrorAs(t, err, &validation)
			require.Equal(t, test.key, validation.Key)
		})
	}
}

func TestMigrateOnStartSetting(t *testing.T) {
	base := map[string]string{
		"DATABASE_URL":     "postgres://example",
		"TELEGRAM_ENABLED": "true",
		"TELEGRAM_TOKEN":   "telegram-secret",
	}
	for _, test := range []struct {
		name    string
		value   string
		unset   bool
		want    bool
		invalid bool
	}{
		{name: "default", unset: true, want: false},
		{name: "true", value: "true", want: true},
		{name: "one", value: "1", want: true},
		{name: "upper true", value: "TRUE", want: true},
		{name: "false", value: "false", want: false},
		{name: "zero", value: "0", want: false},
		{name: "invalid word", value: "yes", invalid: true},
		{name: "explicit empty", value: "", invalid: true},
		{name: "blank", value: "   ", invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := maps.Clone(base)
			if !test.unset {
				env["MIGRATE_ON_START"] = test.value
			}
			settings, err := config.LoadBotsFromLookup(lookupFrom(env))
			if test.invalid {
				var validation *config.ValidationError
				require.ErrorAs(t, err, &validation)
				require.Equal(t, "MIGRATE_ON_START", validation.Key)
				require.NotContains(t, err.Error(), "telegram-secret")
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, settings.MigrateOnStart)
		})
	}
}

func TestLoadBotsKeepsDatabaseValidation(t *testing.T) {
	env := map[string]string{
		"TELEGRAM_ENABLED": "true",
		"TELEGRAM_TOKEN":   "telegram-secret",
		"MIGRATE_ON_START": "true",
	}
	_, err := config.LoadBotsFromLookup(lookupFrom(env))
	var validation *config.ValidationError
	require.ErrorAs(t, err, &validation)
	require.Equal(t, "DATABASE_URL", validation.Key)

	env["DATABASE_URL"] = "postgres://example"
	env["DB_QUERY_TIMEOUT"] = "3s"
	settings, err := config.LoadBotsFromLookup(lookupFrom(env))
	require.NoError(t, err)
	require.Equal(t, "postgres://example", settings.DatabaseURL.Value())
	require.Equal(t, 3*time.Second, settings.DBTimeout)
	require.True(t, settings.MigrateOnStart)
}
