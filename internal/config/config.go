// Package config читает и проверяет конфигурацию запуска.
package config

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	bytesPerMB         = 1024 * 1024
	defaultMaxFileSize = 20
	defaultResponseMB  = 8
	defaultFormats     = "ogg,mp3,m4a,wav"
	speechKitFormats   = "ogg,mp3,wav"
	defaultFileStore   = "./data/files"
	providerMock       = "mock"
	providerYandex     = "yandex"
	providerOpenAI     = "openai"

	defaultWorkerCount        = 4
	defaultWorkerPollInterval = 5 * time.Second
	defaultWorkerLease        = 2 * time.Minute
	defaultRecoveryInterval   = 30 * time.Second
	defaultNotifyTimeout      = 10 * time.Second

	defaultFileCleanupPollInterval  = time.Second
	defaultFileCleanupRetryInterval = 30 * time.Second
	defaultFileCleanupTimeout       = 5 * time.Second
	defaultFileCleanupLease         = 15 * time.Second
	defaultProcessedEventTTL        = 7 * 24 * time.Hour
	defaultProcessedEventPurge      = time.Hour
	defaultOrphanSweepInterval      = time.Hour
	defaultOrphanMinAge             = 24 * time.Hour
	defaultMockDelay                = 3 * time.Second
	defaultSpeechTimeout            = 5 * time.Minute
	defaultLLMSummaryTimeout        = 2 * time.Minute
	defaultLLMChatTimeout           = 30 * time.Second
	defaultLLMContextChars          = 12000
	defaultLLMChunkChars            = 12000
	defaultLLMMaxCalls              = 16
	maxLLMCalls                     = 100
	defaultSearchLimit              = 10
	defaultQueueStatsInterval       = 15 * time.Second
)

// Config — параметры приёма записи, выбора провайдеров и фоновой обработки.
type Config struct {
	MaxResponseBytes   int64
	OpsAddr            string
	QueueStatsInterval time.Duration
	LogLevel           string
	MaxFileSizeBytes   int64
	UploadFormats      []string
	FileStoreDir       string
	TestDataDir        string
	SpeechProvider     string
	LLMProvider        string

	WorkerCount        int
	WorkerPollInterval time.Duration
	WorkerLease        time.Duration
	RecoveryInterval   time.Duration
	RecoveryMaxReturns int64
	NotifyTimeout      time.Duration

	FileCleanupPollInterval  time.Duration
	FileCleanupRetryInterval time.Duration
	FileCleanupTimeout       time.Duration
	FileCleanupLease         time.Duration

	ProcessedEventTTL           time.Duration
	ProcessedEventPurgeInterval time.Duration
	OrphanFileSweepInterval     time.Duration
	OrphanFileMinAge            time.Duration
	MockDelay                   time.Duration
	SpeechTimeout               time.Duration
	LLMSummaryTimeout           time.Duration
	LLMChatTimeout              time.Duration
	LLMContextChars             int
	LLMChunkChars               int
	LLMMaxCalls                 int
	SearchLimit                 int
}

// Load читает конфигурацию из переменных окружения и проверяет её.
func Load() (Config, error) {
	return LoadFromLookup(os.LookupEnv)
}

// LoadFromLookup собирает конфигурацию из произвольного источника значений и проверяет её.
func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	c := Config{
		OpsAddr:            "127.0.0.1:8081",
		QueueStatsInterval: defaultQueueStatsInterval,
		LogLevel:           "info",
		MaxFileSizeBytes:   defaultMaxFileSize * bytesPerMB,
		FileStoreDir:       defaultFileStore,
		SpeechProvider:     providerMock,
		LLMProvider:        providerMock,
		WorkerCount:        defaultWorkerCount,
		WorkerPollInterval: defaultWorkerPollInterval,
		WorkerLease:        defaultWorkerLease,
		RecoveryInterval:   defaultRecoveryInterval,
		NotifyTimeout:      defaultNotifyTimeout,

		FileCleanupPollInterval:  defaultFileCleanupPollInterval,
		FileCleanupRetryInterval: defaultFileCleanupRetryInterval,
		FileCleanupTimeout:       defaultFileCleanupTimeout,
		FileCleanupLease:         defaultFileCleanupLease,

		ProcessedEventTTL:           defaultProcessedEventTTL,
		ProcessedEventPurgeInterval: defaultProcessedEventPurge,
		OrphanFileSweepInterval:     defaultOrphanSweepInterval,
		OrphanFileMinAge:            defaultOrphanMinAge,
		MockDelay:                   defaultMockDelay,
		SpeechTimeout:               defaultSpeechTimeout,
		LLMSummaryTimeout:           defaultLLMSummaryTimeout,
		LLMChatTimeout:              defaultLLMChatTimeout,
		LLMContextChars:             defaultLLMContextChars,
		LLMChunkChars:               defaultLLMChunkChars,
		LLMMaxCalls:                 defaultLLMMaxCalls,
		SearchLimit:                 defaultSearchLimit,
		MaxResponseBytes:            defaultResponseMB * bytesPerMB,
	}
	for _, load := range []func(*Config, func(string) (string, bool)) error{
		loadDiagnostics, loadByteLimits, loadProvidersAndWorkers, loadDurations, loadSearchLimits, loadRecoveryLimit,
	} {
		if err := load(&c, lookup); err != nil {
			return Config{}, err
		}
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func loadLocations(c *Config, lookup func(string) (string, bool)) {
	if v, ok := lookup("FILESTORE_LOCAL_DIR"); ok {
		c.FileStoreDir = v
	}
	if v, ok := lookup("TESTDATA_DIR"); ok {
		c.TestDataDir = v
	}
}

func loadRecoveryLimit(c *Config, lookup func(string) (string, bool)) error {
	if v, ok := lookup("RECOVERY_MAX_RETURNS"); ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			return invalid(
				"RECOVERY_MAX_RETURNS",
				fmt.Sprintf("config: RECOVERY_MAX_RETURNS must be a non-negative integer, got %q", v),
			)
		}
		c.RecoveryMaxReturns = n
	}
	return nil
}

func loadSearchLimits(c *Config, lookup func(string) (string, bool)) error {
	for _, entry := range []struct {
		key string
		dst *int
	}{
		{"LLM_CONTEXT_CHARS", &c.LLMContextChars},
		{"LLM_CHUNK_CHARS", &c.LLMChunkChars},
		{"LLM_MAX_CALLS", &c.LLMMaxCalls},
		{"SEARCH_LIMIT", &c.SearchLimit},
	} {
		if v, ok := lookup(entry.key); ok {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				return invalid(entry.key, fmt.Sprintf("config: %s must be a positive integer, got %q", entry.key, v))
			}
			*entry.dst = n
		}
	}
	return nil
}

// Validate отклоняет неверные параметры с именем параметра; txt и каталог образцов
// допустимы только в тестовом режиме.
func (c Config) Validate() error {
	for _, check := range []func() error{
		c.validateInputs, c.validateWorker, c.validateFileCleanup, c.validateProcessedEvents, c.validateOrphanSweep, c.validateProcessing, c.validateSummary,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	if c.testMode() {
		return nil
	}
	if slices.ContainsFunc(c.UploadFormats, func(f string) bool { return strings.EqualFold(f, "txt") }) {
		return invalid("UPLOAD_FORMATS", "config: UPLOAD_FORMATS may include txt only in test mode")
	}
	if c.TestDataDir != "" {
		return invalid("TESTDATA_DIR", "config: TESTDATA_DIR may be set only in test mode")
	}
	return nil
}

func (c Config) validateProcessedEvents() error {
	if c.ProcessedEventTTL <= 0 {
		return invalid("PROCESSED_EVENT_TTL", "config: PROCESSED_EVENT_TTL must be positive")
	}
	if c.ProcessedEventPurgeInterval <= 0 {
		return invalid("PROCESSED_EVENT_PURGE_INTERVAL", "config: PROCESSED_EVENT_PURGE_INTERVAL must be positive")
	}
	return nil
}

func (c Config) validateOrphanSweep() error {
	if c.OrphanFileSweepInterval <= 0 {
		return invalid("ORPHAN_FILE_SWEEP_INTERVAL", "config: ORPHAN_FILE_SWEEP_INTERVAL must be positive")
	}
	if c.OrphanFileMinAge <= 0 {
		return invalid("ORPHAN_FILE_MIN_AGE", "config: ORPHAN_FILE_MIN_AGE must be positive")
	}
	return nil
}

// ValidateOrphanSweep проверяет, что очистка оставляет время на загрузку, выполнение команды
// и ответ LLM.
func (c Config) ValidateOrphanSweep(b Bots) error {
	if c.OrphanFileMinAge < b.DownloadTimeout+b.CommandTimeout+c.LLMChatTimeout {
		return invalid(
			"ORPHAN_FILE_MIN_AGE",
			"config: ORPHAN_FILE_MIN_AGE must be at least DOWNLOAD_TIMEOUT + COMMAND_TIMEOUT + LLM_CHAT_TIMEOUT",
		)
	}
	return nil
}

func (c Config) validateSummary() error {
	if c.LLMChunkChars < 1 {
		return invalid("LLM_CHUNK_CHARS", "config: LLM_CHUNK_CHARS must be positive")
	}
	if c.LLMMaxCalls < 1 || c.LLMMaxCalls > maxLLMCalls {
		return invalid("LLM_MAX_CALLS", fmt.Sprintf("config: LLM_MAX_CALLS must be between 1 and %d", maxLLMCalls))
	}
	if c.LLMSummaryTimeout > math.MaxInt64/time.Duration(c.LLMMaxCalls) {
		return invalid(
			"LLM_SUMMARY_TIMEOUT",
			"config: LLM_SUMMARY_TIMEOUT multiplied by LLM_MAX_CALLS must fit the step budget",
		)
	}
	return nil
}

func (c Config) validateWorker() error {
	if c.RecoveryMaxReturns < 0 {
		return invalid("RECOVERY_MAX_RETURNS", "config: RECOVERY_MAX_RETURNS must not be negative")
	}
	if c.WorkerCount < 1 {
		return invalid("WORKER_COUNT", "config: WORKER_COUNT must be at least 1")
	}
	if c.WorkerPollInterval <= 0 {
		return invalid("WORKER_POLL_INTERVAL", "config: WORKER_POLL_INTERVAL must be positive")
	}
	if c.WorkerLease <= c.WorkerPollInterval {
		return invalid("WORKER_LEASE", "config: WORKER_LEASE must be greater than WORKER_POLL_INTERVAL")
	}
	if c.RecoveryInterval <= 0 {
		return invalid("RECOVERY_INTERVAL", "config: RECOVERY_INTERVAL must be positive")
	}
	if c.NotifyTimeout <= 0 {
		return invalid("NOTIFY_TIMEOUT", "config: NOTIFY_TIMEOUT must be positive")
	}
	return nil
}

func (c Config) validateFileCleanup() error {
	if c.FileCleanupPollInterval <= 0 {
		return invalid("FILE_CLEANUP_POLL_INTERVAL", "config: FILE_CLEANUP_POLL_INTERVAL must be positive")
	}
	if c.FileCleanupRetryInterval <= 0 {
		return invalid("FILE_CLEANUP_RETRY_INTERVAL", "config: FILE_CLEANUP_RETRY_INTERVAL must be positive")
	}
	if c.FileCleanupTimeout <= 0 {
		return invalid("FILE_CLEANUP_TIMEOUT", "config: FILE_CLEANUP_TIMEOUT must be positive")
	}
	if c.FileCleanupLease <= c.FileCleanupTimeout || c.FileCleanupLease-c.FileCleanupTimeout < c.FileCleanupTimeout {
		return invalid("FILE_CLEANUP_LEASE", "config: FILE_CLEANUP_LEASE must be at least twice FILE_CLEANUP_TIMEOUT")
	}
	return nil
}

func validSpeechKitFormats(formats []string) bool {
	supported := strings.Split(speechKitFormats, ",")
	for _, format := range formats {
		if !slices.Contains(supported, strings.ToLower(format)) {
			return false
		}
	}
	return true
}

func uploadFormats(provider string, lookup func(string) (string, bool)) []string {
	if value, configured := lookup("UPLOAD_FORMATS"); configured {
		return splitFormats(value)
	}
	if provider == providerYandex {
		return splitFormats(speechKitFormats)
	}
	return splitFormats(defaultFormats)
}

func (c Config) testMode() bool {
	return c.SpeechProvider == providerMock && c.LLMProvider == providerMock
}

func splitFormats(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, strings.ToLower(p))
		}
	}
	return out
}

func loadByteLimits(c *Config, lookup func(string) (string, bool)) error {
	if v, ok := lookup("MAX_RESPONSE_BYTES"); ok {
		limit, err := strconv.ParseInt(v, 10, 64)
		if err != nil || limit <= 0 || limit == math.MaxInt64 {
			return invalid("MAX_RESPONSE_BYTES", "config: MAX_RESPONSE_BYTES must allow a one-byte overflow check")
		}
		c.MaxResponseBytes = limit
	}
	if v, ok := lookup("MAX_FILE_SIZE_MB"); ok {
		mb, err := strconv.ParseInt(v, 10, 64)
		if err != nil || mb <= 0 || mb > math.MaxInt64/bytesPerMB {
			return invalid(
				"MAX_FILE_SIZE_MB",
				fmt.Sprintf("config: MAX_FILE_SIZE_MB must be a positive integer, got %q", v),
			)
		}
		c.MaxFileSizeBytes = mb * bytesPerMB
	}
	return nil
}

func loadDurations(c *Config, lookup func(string) (string, bool)) error {
	for _, d := range []struct {
		key string
		dst *time.Duration
	}{
		{"WORKER_POLL_INTERVAL", &c.WorkerPollInterval},
		{"WORKER_LEASE", &c.WorkerLease},
		{"RECOVERY_INTERVAL", &c.RecoveryInterval},
		{"NOTIFY_TIMEOUT", &c.NotifyTimeout},
		{"FILE_CLEANUP_POLL_INTERVAL", &c.FileCleanupPollInterval},
		{"FILE_CLEANUP_RETRY_INTERVAL", &c.FileCleanupRetryInterval},
		{"FILE_CLEANUP_TIMEOUT", &c.FileCleanupTimeout},
		{"FILE_CLEANUP_LEASE", &c.FileCleanupLease},
		{"PROCESSED_EVENT_TTL", &c.ProcessedEventTTL},
		{"PROCESSED_EVENT_PURGE_INTERVAL", &c.ProcessedEventPurgeInterval},
		{"ORPHAN_FILE_SWEEP_INTERVAL", &c.OrphanFileSweepInterval},
		{"ORPHAN_FILE_MIN_AGE", &c.OrphanFileMinAge},
		{"MOCK_DELAY", &c.MockDelay},
		{"SPEECH_TIMEOUT", &c.SpeechTimeout},
		{"LLM_SUMMARY_TIMEOUT", &c.LLMSummaryTimeout},
		{"LLM_CHAT_TIMEOUT", &c.LLMChatTimeout},
	} {
		if v, ok := lookup(d.key); ok {
			parsed, err := time.ParseDuration(v)
			if err != nil {
				return invalid(d.key, fmt.Sprintf("config: %s must be a duration, got %q", d.key, v))
			}
			*d.dst = parsed
		}
	}
	return nil
}

func (c Config) validateInputs() error {
	if c.MaxFileSizeBytes <= 0 {
		return invalid("MAX_FILE_SIZE_MB", "config: MAX_FILE_SIZE_MB must be positive")
	}
	if len(c.UploadFormats) == 0 {
		return invalid("UPLOAD_FORMATS", "config: UPLOAD_FORMATS must not be empty")
	}
	if c.FileStoreDir == "" {
		return invalid("FILESTORE_LOCAL_DIR", "config: FILESTORE_LOCAL_DIR must not be empty")
	}
	if !slices.Contains([]string{providerMock, providerYandex, providerOpenAI}, c.SpeechProvider) {
		return invalid("SPEECH_PROVIDER", fmt.Sprintf("config: unknown SPEECH_PROVIDER %q", c.SpeechProvider))
	}
	if c.SpeechProvider == providerYandex && !validSpeechKitFormats(c.UploadFormats) {
		return invalid("UPLOAD_FORMATS", "config: UPLOAD_FORMATS for yandex must contain only ogg, mp3, or wav")
	}
	if !slices.Contains([]string{providerMock, providerOpenAI}, c.LLMProvider) {
		return invalid("LLM_PROVIDER", fmt.Sprintf("config: unknown LLM_PROVIDER %q", c.LLMProvider))
	}
	return nil
}

func (c Config) validateProcessing() error {
	if c.MockDelay < 0 {
		return invalid("MOCK_DELAY", "config: MOCK_DELAY must not be negative")
	}
	if c.SpeechTimeout <= 0 {
		return invalid("SPEECH_TIMEOUT", "config: SPEECH_TIMEOUT must be positive")
	}
	if c.LLMSummaryTimeout <= 0 {
		return invalid("LLM_SUMMARY_TIMEOUT", "config: LLM_SUMMARY_TIMEOUT must be positive")
	}
	if c.LLMChatTimeout <= 0 {
		return invalid("LLM_CHAT_TIMEOUT", "config: LLM_CHAT_TIMEOUT must be positive")
	}
	if c.LLMContextChars < 1 {
		return invalid("LLM_CONTEXT_CHARS", "config: LLM_CONTEXT_CHARS must be positive")
	}
	if c.SearchLimit < 1 {
		return invalid("SEARCH_LIMIT", "config: SEARCH_LIMIT must be positive")
	}
	return nil
}

func loadProvidersAndWorkers(c *Config, lookup func(string) (string, bool)) error {
	loadLocations(c, lookup)
	if v, ok := lookup("SPEECH_PROVIDER"); ok {
		c.SpeechProvider = v
	}
	c.UploadFormats = uploadFormats(c.SpeechProvider, lookup)
	if v, ok := lookup("LLM_PROVIDER"); ok {
		c.LLMProvider = v
	}
	if v, ok := lookup("WORKER_COUNT"); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return invalid("WORKER_COUNT", fmt.Sprintf("config: WORKER_COUNT must be an integer, got %q", v))
		}
		c.WorkerCount = n
	}
	return nil
}
