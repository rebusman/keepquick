package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultSpeechModel   = "general"
	defaultSpeechPoll    = 10 * time.Second
	defaultRetryBase     = 10 * time.Second
	defaultRetryMax      = 10 * time.Minute
	defaultRetryAttempts = 5
)

// Providers содержит проверенные параметры выбранных клиентов и расписания обработки.
type Providers struct {
	YandexKey, LLMKey         Secret
	YandexFolder, YandexModel string
	LLMURL, LLMModel          string
	SpeechPoll, SpeechWait    time.Duration
	RetryBase, RetryMax       time.Duration
	RetryAttempts             int
}

// LoadProviders читает секреты и параметры выбранных клиентов из окружения.
func LoadProviders(cfg Config) (Providers, error) {
	return LoadProvidersFromLookup(cfg, os.LookupEnv)
}

// LoadProvidersFromLookup проверяет параметры до сетевых вызовов.
func LoadProvidersFromLookup(cfg Config, lookup func(string) (string, bool)) (Providers, error) {
	p := Providers{
		SpeechPoll: defaultSpeechPoll, SpeechWait: time.Hour,
		RetryBase: defaultRetryBase, RetryMax: defaultRetryMax, RetryAttempts: defaultRetryAttempts,
	}
	if err := p.loadCredentials(cfg, lookup); err != nil {
		return Providers{}, err
	}
	if cfg.SpeechProvider == providerYandex {
		p.YandexModel = defaultSpeechModel
		if value, configured := lookup("SPEECH_MODEL"); configured {
			p.YandexModel = strings.TrimSpace(value)
			if p.YandexModel == "" {
				return Providers{}, invalid("SPEECH_MODEL", "config: SPEECH_MODEL must not be empty")
			}
		}
	}
	if err := p.loadSchedule(lookup); err != nil {
		return Providers{}, err
	}
	return p, nil
}

func (p *Providers) loadCredentials(cfg Config, lookup func(string) (string, bool)) error {
	if cfg.SpeechProvider == providerOpenAI {
		return invalid("SPEECH_PROVIDER", "config: SPEECH_PROVIDER=openai is unavailable in this build")
	}
	fields := []struct {
		key      string
		dst      *string
		required bool
	}{
		{"SPEECH_YANDEX_FOLDER_ID", &p.YandexFolder, cfg.SpeechProvider == providerYandex},
		{"LLM_BASE_URL", &p.LLMURL, cfg.LLMProvider == providerOpenAI},
		{"LLM_MODEL", &p.LLMModel, cfg.LLMProvider == providerOpenAI},
	}
	for _, field := range fields {
		if !field.required {
			continue
		}
		value, _ := lookup(field.key)
		*field.dst = strings.TrimSpace(value)
		if *field.dst == "" {
			return invalid(field.key, fmt.Sprintf("config: %s must not be empty", field.key))
		}
	}
	for _, field := range []struct {
		key      string
		dst      *Secret
		required bool
	}{
		{"SPEECH_YANDEX_API_KEY", &p.YandexKey, cfg.SpeechProvider == providerYandex},
		{"LLM_API_KEY", &p.LLMKey, cfg.LLMProvider == providerOpenAI},
	} {
		value, _ := lookup(field.key)
		*field.dst = Secret(strings.TrimSpace(value))
		if field.required && *field.dst == "" {
			return invalid(field.key, fmt.Sprintf("config: %s must not be empty", field.key))
		}
	}
	if p.LLMURL != "" {
		u, err := url.Parse(p.LLMURL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
			(u.Scheme != "https" && (u.Scheme != "http" || !localProviderHost(u.Hostname()))) {
			return invalid("LLM_BASE_URL", "config: LLM_BASE_URL must use HTTPS or local HTTP")
		}
	}
	return nil
}

func localProviderHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func (p *Providers) loadSchedule(lookup func(string) (string, bool)) error {
	for _, field := range []struct {
		key string
		dst *time.Duration
	}{
		{"SPEECH_POLL_INTERVAL", &p.SpeechPoll}, {"SPEECH_MAX_WAIT", &p.SpeechWait},
		{"RETRY_BASE_DELAY", &p.RetryBase}, {"RETRY_MAX_DELAY", &p.RetryMax},
	} {
		if value, ok := lookup(field.key); ok {
			parsed, err := time.ParseDuration(value)
			if err != nil || parsed <= 0 {
				return invalid(field.key, fmt.Sprintf("config: %s must be a positive duration", field.key))
			}
			*field.dst = parsed
		}
	}
	if p.RetryMax < p.RetryBase {
		return invalid("RETRY_MAX_DELAY", "config: RETRY_MAX_DELAY must be at least RETRY_BASE_DELAY")
	}
	if value, ok := lookup("RETRY_MAX_ATTEMPTS"); ok {
		attempts, err := strconv.Atoi(value)
		if err != nil || attempts < 1 {
			return invalid("RETRY_MAX_ATTEMPTS", "config: RETRY_MAX_ATTEMPTS must be positive")
		}
		p.RetryAttempts = attempts
	}
	return nil
}
