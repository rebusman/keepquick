package main

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
)

func TestConfigParameterUsesExactProviderKey(t *testing.T) {
	_, err := config.LoadProvidersFromLookup(config.Config{SpeechProvider: "openai"},
		func(string) (string, bool) { return "", false })
	require.Error(t, err)
	require.Equal(t, "SPEECH_PROVIDER", configParameter(err))
	require.Equal(t, "SPEECH_PROVIDER", configParameter(fmt.Errorf("startup: %w", err)))
}

func TestConfigParameterIgnoresUnrelatedErrorText(t *testing.T) {
	err := errors.New("unrelated PRIVATE_TOKEN_WITH_UNDERSCORE")
	require.Equal(t, "configuration", configParameter(err))
	validation := &config.ValidationError{Key: "LOG_LEVEL", Message: "unrelated PRIVATE_TOKEN_WITH_UNDERSCORE"}
	require.Equal(t, "LOG_LEVEL", configParameter(fmt.Errorf("startup layer: %w", validation)))
}

func TestRunPreservesTypedConfigurationError(t *testing.T) {
	const payload = "PRIVATE_TOKEN_WITH_UNDERSCORE"
	t.Setenv("MAX_FILE_SIZE_MB", payload)
	var output bytes.Buffer
	err := run(t.Context(), slog.New(slog.NewJSONHandler(&output, nil)))
	validation, ok := errors.AsType[*config.ValidationError](err)
	require.True(t, ok)
	require.Equal(t, "MAX_FILE_SIZE_MB", validation.Key)
	require.Contains(t, output.String(), `"parameter":"MAX_FILE_SIZE_MB"`)
	require.NotContains(t, output.String(), payload)
}

func TestConnectInvalidDatabaseURLCarriesKey(t *testing.T) {
	const payload = "%private-database-url"
	pool, err := connect(t.Context(), config.Bots{DatabaseURL: config.Secret(payload)})
	require.Nil(t, pool)
	validation, ok := errors.AsType[*config.ValidationError](err)
	require.True(t, ok)
	require.Equal(t, "DATABASE_URL", validation.Key)
	require.NotContains(t, validation.Error(), payload)
}
