package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

// Bots содержит параметры запуска T07. Секреты читаются из окружения.
type Bots struct {
	MaxResponseBytes                                            int64
	TelegramEnabled, VKEnabled                                  bool
	MigrateOnStart                                              bool
	TelegramToken, VKToken, VKSecret, VKConfirmation            Secret
	DatabaseURL                                                 Secret
	HTTPAddr                                                    string
	CommandTimeout, DownloadTimeout, DBTimeout, ShutdownTimeout time.Duration
	SendTimeout, CommandBudget                                  time.Duration
	PageSize                                                    int
}

const (
	defaultCommandTimeout  = 10 * time.Second
	defaultDownloadTimeout = time.Minute
	defaultSendTimeout     = 10 * time.Second
	defaultDBTimeout       = 5 * time.Second
	defaultShutdownTimeout = 30 * time.Second
	defaultPageSize        = 10
)

// LoadBots читает и проверяет настройки запуска транспортов.
func LoadBots() (Bots, error) {
	return LoadBotsFromLookup(os.LookupEnv)
}

// LoadBotsFromLookup проверяет параметры из переданного источника окружения.
func LoadBotsFromLookup(lookup func(string) (string, bool)) (Bots, error) {
	var c Bots
	c.HTTPAddr = ":8080"
	c.PageSize = defaultPageSize
	if err := c.loadEnabled(lookup); err != nil {
		return Bots{}, err
	}
	if err := c.loadMigration(lookup); err != nil {
		return Bots{}, err
	}
	if err := c.loadTokens(lookup); err != nil {
		return Bots{}, err
	}
	db, err := LoadDatabaseFromLookup(lookup)
	if err != nil {
		return Bots{}, err
	}
	c.DatabaseURL, c.DBTimeout = db.DatabaseURL, db.DBTimeout
	if value, ok := lookup("HTTP_ADDR"); ok {
		c.HTTPAddr = strings.TrimSpace(value)
		if c.HTTPAddr == "" {
			return Bots{}, invalid("HTTP_ADDR", "config: HTTP_ADDR must not be empty")
		}
	}
	if timeoutErr := c.loadTimeouts(lookup); timeoutErr != nil {
		return Bots{}, timeoutErr
	}
	return c, nil
}

func (c *Bots) loadTimeouts(lookup func(string) (string, bool)) error {
	for _, entry := range []struct {
		key      string
		target   *time.Duration
		fallback time.Duration
	}{
		{"COMMAND_TIMEOUT", &c.CommandTimeout, defaultCommandTimeout},
		{"DOWNLOAD_TIMEOUT", &c.DownloadTimeout, defaultDownloadTimeout},
		{"SEND_TIMEOUT", &c.SendTimeout, defaultSendTimeout},
		{"SHUTDOWN_TIMEOUT", &c.ShutdownTimeout, defaultShutdownTimeout},
	} {
		*entry.target = entry.fallback
		if value, ok := lookup(entry.key); ok {
			parsed, err := time.ParseDuration(value)
			if err != nil || parsed <= 0 {
				return invalid(entry.key, fmt.Sprintf("config: %s must be a positive duration", entry.key))
			}
			*entry.target = parsed
		}
	}
	return nil
}

func (c *Bots) loadEnabled(lookup func(string) (string, bool)) error {
	for _, entry := range []struct {
		key    string
		target *bool
	}{{"TELEGRAM_ENABLED", &c.TelegramEnabled}, {"VK_ENABLED", &c.VKEnabled}} {
		value, _ := lookup(entry.key)
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "true", "1":
			*entry.target = true
		case "", "false", "0":
		default:
			return invalid(entry.key, fmt.Sprintf("config: %s must be true or false", entry.key))
		}
	}
	if !c.TelegramEnabled && !c.VKEnabled {
		return invalid("TELEGRAM_ENABLED", "config: enable TELEGRAM_ENABLED or VK_ENABLED")
	}
	return nil
}

func (c *Bots) loadTokens(lookup func(string) (string, bool)) error {
	for _, entry := range []struct {
		key      string
		target   *Secret
		required bool
	}{
		{"TELEGRAM_TOKEN", &c.TelegramToken, c.TelegramEnabled},
		{"VK_GROUP_TOKEN", &c.VKToken, c.VKEnabled},
		{"VK_CALLBACK_SECRET", &c.VKSecret, c.VKEnabled},
		{"VK_CONFIRMATION_CODE", &c.VKConfirmation, c.VKEnabled},
	} {
		if value, ok := lookup(entry.key); ok {
			*entry.target = Secret(strings.TrimSpace(value))
		}
		if *entry.target == "" && entry.required {
			return invalid(entry.key, fmt.Sprintf("config: %s must not be empty", entry.key))
		}
	}
	return nil
}

func (c *Bots) loadMigration(lookup func(string) (string, bool)) error {
	if value, ok := lookup("MIGRATE_ON_START"); ok {
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "true", "1":
			c.MigrateOnStart = true
		case "false", "0":
		default:
			return invalid("MIGRATE_ON_START", "config: MIGRATE_ON_START must be true or false")
		}
	}
	return nil
}
