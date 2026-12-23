package config_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
)

func TestValidationErrorsCarryExactKey(t *testing.T) {
	lookup := func(values map[string]string) func(string) (string, bool) {
		return func(key string) (string, bool) { value, ok := values[key]; return value, ok }
	}
	_, appErr := config.LoadFromLookup(lookup(map[string]string{"MAX_FILE_SIZE_MB": "bad"}))
	_, opsErr := config.LoadFromLookup(lookup(map[string]string{"LOG_LEVEL": "unknown"}))
	_, botsErr := config.LoadBotsFromLookup(lookup(map[string]string{
		"TELEGRAM_ENABLED": "true",
		"TELEGRAM_TOKEN":   "private-token",
		"DATABASE_URL":     "postgres://example",
		"DB_QUERY_TIMEOUT": "bad",
	}))
	_, providerErr := config.LoadProvidersFromLookup(config.Config{SpeechProvider: "openai"}, lookup(nil))
	for _, tc := range []struct {
		name string
		err  error
		key  string
	}{
		{"application", appErr, "MAX_FILE_SIZE_MB"},
		{"diagnostics", opsErr, "LOG_LEVEL"},
		{"bots", botsErr, "DB_QUERY_TIMEOUT"},
		{"provider", providerErr, "SPEECH_PROVIDER"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, tc.err)
			wrapped := fmt.Errorf("startup layer: %w", tc.err)
			validation, ok := errors.AsType[*config.ValidationError](wrapped)
			require.True(t, ok)
			require.Equal(t, tc.key, validation.Key)
			require.NotContains(t, validation.Error(), "private-token")
		})
	}
}
