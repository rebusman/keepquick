package config_test

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"keepquick/internal/config"
)

func TestLoadBots(t *testing.T) {
	base := map[string]string{
		"DATABASE_URL":         "postgres://example",
		"TELEGRAM_TOKEN":       "telegram-secret",
		"VK_GROUP_TOKEN":       "vk-token",
		"VK_CALLBACK_SECRET":   "vk-secret",
		"VK_CONFIRMATION_CODE": "vk-confirmation",
	}
	for _, test := range []struct {
		name             string
		telegram, vk     string
		missing, invalid string
	}{
		{name: "Telegram only", telegram: "true", missing: "VK_CALLBACK_SECRET"},
		{name: "VK only", vk: "true", missing: "TELEGRAM_TOKEN"},
		{name: "both", telegram: "true", vk: "true"},
		{name: "neither", invalid: "TELEGRAM_ENABLED"},
		{name: "missing Telegram token", telegram: "true", missing: "TELEGRAM_TOKEN", invalid: "TELEGRAM_TOKEN"},
		{name: "missing VK token", vk: "true", missing: "VK_GROUP_TOKEN", invalid: "VK_GROUP_TOKEN"},
		{name: "missing VK secret", vk: "true", missing: "VK_CALLBACK_SECRET", invalid: "VK_CALLBACK_SECRET"},
		{name: "missing confirmation", vk: "true", missing: "VK_CONFIRMATION_CODE", invalid: "VK_CONFIRMATION_CODE"},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := maps.Clone(base)
			env["TELEGRAM_ENABLED"], env["VK_ENABLED"] = test.telegram, test.vk
			env["DB_QUERY_TIMEOUT"] = "2s"
			delete(env, test.missing)
			settings, err := config.LoadBotsFromLookup(
				func(key string) (string, bool) { v, ok := env[key]; return v, ok },
			)
			if test.invalid != "" {
				require.ErrorContains(t, err, test.invalid)
				require.NotContains(t, err.Error(), "telegram-secret")
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.telegram == "true", settings.TelegramEnabled)
			require.Equal(t, test.vk == "true", settings.VKEnabled)
			require.Equal(t, 2*time.Second, settings.DBTimeout)
		})
	}
}
