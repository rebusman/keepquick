package config

import (
	"os"
	"strings"
	"time"
)

// Database — параметры подключения к БД; подкоманда migrate не требует токенов ботов.
type Database struct {
	DatabaseURL Secret
	DBTimeout   time.Duration
}

// LoadDatabase читает и проверяет параметры БД из окружения.
func LoadDatabase() (Database, error) {
	return LoadDatabaseFromLookup(os.LookupEnv)
}

// LoadDatabaseFromLookup проверяет параметры БД из переданного источника окружения.
func LoadDatabaseFromLookup(lookup func(string) (string, bool)) (Database, error) {
	d := Database{DBTimeout: defaultDBTimeout}
	if value, ok := lookup("DATABASE_URL"); ok {
		d.DatabaseURL = Secret(strings.TrimSpace(value))
	}
	if d.DatabaseURL == "" {
		return Database{}, invalid("DATABASE_URL", "config: DATABASE_URL must not be empty")
	}
	if value, ok := lookup("DB_QUERY_TIMEOUT"); ok {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return Database{}, invalid("DB_QUERY_TIMEOUT", "config: DB_QUERY_TIMEOUT must be a positive duration")
		}
		d.DBTimeout = parsed
	}
	return d, nil
}
