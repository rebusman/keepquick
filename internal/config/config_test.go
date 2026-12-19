package config_test

import (
	"strings"
	"testing"
	"time"

	"keepquick/internal/config"
)

func lookupFrom(m map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := m[key]
		return v, ok
	}
}

func load(t *testing.T, env map[string]string) (config.Config, error) {
	t.Helper()
	return config.LoadFromLookup(lookupFrom(env))
}

func TestLoadValues(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.MaxFileSizeBytes != 20*1024*1024 {
		t.Fatalf("MaxFileSizeBytes = %d, want 20 MB", c.MaxFileSizeBytes)
	}
	if strings.Join(c.UploadFormats, ",") != "ogg,mp3,m4a,wav" {
		t.Fatalf("UploadFormats = %v, want default formats", c.UploadFormats)
	}
	if c.FileStoreDir != "./data/files" {
		t.Fatalf("FileStoreDir = %q, want ./data/files", c.FileStoreDir)
	}
	if c.TestDataDir != "" {
		t.Fatalf("TestDataDir = %q, want empty", c.TestDataDir)
	}

	c, err = load(t, map[string]string{"MAX_FILE_SIZE_MB": "5", "UPLOAD_FORMATS": "OGG, Wav"})
	if err != nil {
		t.Fatalf("override: %v", err)
	}
	if c.MaxFileSizeBytes != 5*1024*1024 {
		t.Fatalf("MaxFileSizeBytes = %d, want 5 MB", c.MaxFileSizeBytes)
	}
	if strings.Join(c.UploadFormats, ",") != "ogg,wav" {
		t.Fatalf("UploadFormats = %v, want [ogg wav]", c.UploadFormats)
	}
}

func TestLoadRestrictions(t *testing.T) {
	cases := []struct {
		name      string
		env       map[string]string
		wantParam string
	}{
		{
			"txt with real speech",
			map[string]string{"UPLOAD_FORMATS": "ogg,txt", "SPEECH_PROVIDER": "yandex"},
			"UPLOAD_FORMATS",
		},
		{
			"testdata with real llm",
			map[string]string{"TESTDATA_DIR": "./x", "LLM_PROVIDER": "openai"},
			"TESTDATA_DIR",
		},
		{"unknown speech", map[string]string{"SPEECH_PROVIDER": "mok"}, "SPEECH_PROVIDER"},
		{"empty llm", map[string]string{"LLM_PROVIDER": ""}, "LLM_PROVIDER"},
		{"uppercase text", map[string]string{"UPLOAD_FORMATS": "ogg,TXT", "LLM_PROVIDER": "openai"}, "UPLOAD_FORMATS"},
		{"overflow", map[string]string{"MAX_FILE_SIZE_MB": "17592186044417"}, "MAX_FILE_SIZE_MB"},
		{"bad max size", map[string]string{"MAX_FILE_SIZE_MB": "abc"}, "MAX_FILE_SIZE_MB"},
		{"zero max size", map[string]string{"MAX_FILE_SIZE_MB": "0"}, "MAX_FILE_SIZE_MB"},
		{"empty formats", map[string]string{"UPLOAD_FORMATS": ""}, "UPLOAD_FORMATS"},
		{"empty filestore dir", map[string]string{"FILESTORE_LOCAL_DIR": ""}, "FILESTORE_LOCAL_DIR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, tc.env)
			if err == nil || !strings.Contains(err.Error(), tc.wantParam) {
				t.Fatalf("err = %v, want mentioning %s", err, tc.wantParam)
			}
		})
	}

	if _, err := load(t, map[string]string{"UPLOAD_FORMATS": "ogg,txt", "TESTDATA_DIR": "./x"}); err != nil {
		t.Fatalf("txt and testdata allowed in test mode: %v", err)
	}
}

func TestSpeechKitUploadFormats(t *testing.T) {
	c, err := load(t, map[string]string{"SPEECH_PROVIDER": "yandex"})
	if err != nil || strings.Join(c.UploadFormats, ",") != "ogg,mp3,wav" {
		t.Fatalf("SpeechKit defaults: formats=%v, err=%v", c.UploadFormats, err)
	}
	c, err = load(t, map[string]string{"SPEECH_PROVIDER": "yandex", "UPLOAD_FORMATS": "MP3, wav"})
	if err != nil || strings.Join(c.UploadFormats, ",") != "mp3,wav" {
		t.Fatalf("SpeechKit subset: formats=%v, err=%v", c.UploadFormats, err)
	}
	for _, invalid := range []string{"ogg,M4A", "aac", "opus", ""} {
		_, err = load(t, map[string]string{"SPEECH_PROVIDER": "yandex", "UPLOAD_FORMATS": invalid})
		if err == nil || !strings.Contains(err.Error(), "UPLOAD_FORMATS") {
			t.Errorf("UPLOAD_FORMATS=%q: err=%v", invalid, err)
		}
	}
}

func TestProviderConfiguration(t *testing.T) {
	c, err := load(t, map[string]string{"SPEECH_PROVIDER": "yandex"})
	if err != nil {
		t.Fatal(err)
	}
	p, err := config.LoadProvidersFromLookup(c, lookupFrom(map[string]string{
		"SPEECH_YANDEX_API_KEY": "test-key", "SPEECH_YANDEX_FOLDER_ID": "test-folder",
	}))
	if err != nil || p.YandexFolder != "test-folder" {
		t.Fatalf("could not load SpeechKit configuration: %v", err)
	}
	c, err = load(t, map[string]string{"LLM_PROVIDER": "openai"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = config.LoadProvidersFromLookup(c, lookupFrom(map[string]string{
		"LLM_BASE_URL": "https://user:private@example.invalid/v1", "LLM_API_KEY": "test-key", "LLM_MODEL": "model",
	}))
	if err == nil || !strings.Contains(err.Error(), "LLM_BASE_URL") || strings.Contains(err.Error(), "private") {
		t.Fatalf("wanted sanitized LLM_BASE_URL error, got %v", err)
	}
}

func TestSpeechKitRejectsEmptyModel(t *testing.T) {
	c, err := load(t, map[string]string{"SPEECH_PROVIDER": "yandex"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = config.LoadProvidersFromLookup(c, lookupFrom(map[string]string{
		"SPEECH_YANDEX_API_KEY": "test-key", "SPEECH_YANDEX_FOLDER_ID": "test-folder", "SPEECH_MODEL": " ",
	}))
	if err == nil || !strings.Contains(err.Error(), "SPEECH_MODEL") {
		t.Fatalf("want SPEECH_MODEL error for blank model, got %v", err)
	}
}

func TestSpeechKitModel(t *testing.T) {
	c, err := load(t, map[string]string{"SPEECH_PROVIDER": "yandex"})
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"SPEECH_YANDEX_API_KEY": "test-key", "SPEECH_YANDEX_FOLDER_ID": "test-folder"}
	p, err := config.LoadProvidersFromLookup(c, lookupFrom(env))
	if err != nil || p.YandexModel != "general" {
		t.Fatalf("default model = %q, err = %v", p.YandexModel, err)
	}
	env["SPEECH_MODEL"] = " custom-model "
	p, err = config.LoadProvidersFromLookup(c, lookupFrom(env))
	if err != nil || p.YandexModel != "custom-model" {
		t.Fatalf("configured model = %q, err = %v", p.YandexModel, err)
	}
}

func TestLoadWorkerDefaults(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.WorkerCount != 4 {
		t.Fatalf("WorkerCount = %d, want 4", c.WorkerCount)
	}
	if c.WorkerPollInterval != 5*time.Second {
		t.Fatalf("WorkerPollInterval = %v, want 5s", c.WorkerPollInterval)
	}
	if c.WorkerLease != 2*time.Minute {
		t.Fatalf("WorkerLease = %v, want 2m", c.WorkerLease)
	}
	if c.MockDelay != 3*time.Second {
		t.Fatalf("MockDelay = %v, want 3s", c.MockDelay)
	}
	if c.SpeechTimeout != 5*time.Minute {
		t.Fatalf("SpeechTimeout = %v, want 5m", c.SpeechTimeout)
	}
	if c.LLMSummaryTimeout != 2*time.Minute {
		t.Fatalf("LLMSummaryTimeout = %v, want 2m", c.LLMSummaryTimeout)
	}
	if c.RecoveryInterval != 30*time.Second {
		t.Fatalf("RecoveryInterval = %v, want 30s", c.RecoveryInterval)
	}
	if c.NotifyTimeout != 10*time.Second {
		t.Fatalf("NotifyTimeout = %v, want 10s", c.NotifyTimeout)
	}
}

func TestNotifyTimeoutSetting(t *testing.T) {
	c, err := load(t, map[string]string{"NOTIFY_TIMEOUT": "250ms"})
	if err != nil || c.NotifyTimeout != 250*time.Millisecond {
		t.Fatalf("NotifyTimeout override = %v, %v; want 250ms", c.NotifyTimeout, err)
	}
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{"empty", map[string]string{"NOTIFY_TIMEOUT": ""}},
		{"zero", map[string]string{"NOTIFY_TIMEOUT": "0s"}},
		{"negative", map[string]string{"NOTIFY_TIMEOUT": "-1s"}},
		{"bad duration", map[string]string{"NOTIFY_TIMEOUT": "soon"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, loadErr := load(t, tc.env)
			if loadErr == nil || !strings.Contains(loadErr.Error(), "NOTIFY_TIMEOUT") {
				t.Fatalf("err = %v, want mentioning NOTIFY_TIMEOUT", loadErr)
			}
		})
	}
}

func TestLoadWorkerOverrides(t *testing.T) {
	c, err := load(t, map[string]string{
		"WORKER_COUNT": "2", "WORKER_POLL_INTERVAL": "1s", "WORKER_LEASE": "30s",
		"RECOVERY_INTERVAL": "2m",
		"MOCK_DELAY":        "0s", "SPEECH_TIMEOUT": "1m", "LLM_SUMMARY_TIMEOUT": "45s",
	})
	if err != nil {
		t.Fatalf("override: %v", err)
	}
	if c.WorkerCount != 2 || c.WorkerPollInterval != time.Second || c.WorkerLease != 30*time.Second {
		t.Fatalf("worker overrides not applied: %+v", c)
	}
	if c.RecoveryInterval != 2*time.Minute {
		t.Fatalf("RecoveryInterval = %v, want 2m", c.RecoveryInterval)
	}
	if c.MockDelay != 0 || c.SpeechTimeout != time.Minute || c.LLMSummaryTimeout != 45*time.Second {
		t.Fatalf("client overrides not applied: %+v", c)
	}
}

func TestLoadSearchChatSettings(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.LLMChatTimeout != 30*time.Second || c.LLMContextChars != 12000 || c.SearchLimit != 10 {
		t.Fatalf("search/chat defaults not applied: %+v", c)
	}
	c, err = load(t, map[string]string{
		"LLM_CHAT_TIMEOUT": "30s", "LLM_CONTEXT_CHARS": "4000", "SEARCH_LIMIT": "5",
	})
	if err != nil || c.LLMChatTimeout != 30*time.Second || c.LLMContextChars != 4000 || c.SearchLimit != 5 {
		t.Fatalf("search/chat overrides not applied: %+v, %v", c, err)
	}
	for _, tc := range []struct {
		name      string
		env       map[string]string
		wantParam string
	}{
		{"zero chat timeout", map[string]string{"LLM_CHAT_TIMEOUT": "0s"}, "LLM_CHAT_TIMEOUT"},
		{"bad chat timeout", map[string]string{"LLM_CHAT_TIMEOUT": "soon"}, "LLM_CHAT_TIMEOUT"},
		{"zero context", map[string]string{"LLM_CONTEXT_CHARS": "0"}, "LLM_CONTEXT_CHARS"},
		{"bad context", map[string]string{"LLM_CONTEXT_CHARS": "abc"}, "LLM_CONTEXT_CHARS"},
		{"zero search limit", map[string]string{"SEARCH_LIMIT": "0"}, "SEARCH_LIMIT"},
		{"bad search limit", map[string]string{"SEARCH_LIMIT": "abc"}, "SEARCH_LIMIT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, loadErr := load(t, tc.env)
			if loadErr == nil || !strings.Contains(loadErr.Error(), tc.wantParam) {
				t.Fatalf("err = %v, want mentioning %s", loadErr, tc.wantParam)
			}
		})
	}
}

func TestLoadFileCleanupSettings(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if c.FileCleanupPollInterval != time.Second || c.FileCleanupRetryInterval != 30*time.Second ||
		c.FileCleanupTimeout != 5*time.Second || c.FileCleanupLease != 15*time.Second {
		t.Fatalf("cleanup defaults not applied: %+v", c)
	}
	c, err = load(t, map[string]string{
		"FILE_CLEANUP_POLL_INTERVAL": "2s", "FILE_CLEANUP_RETRY_INTERVAL": "1m",
		"FILE_CLEANUP_TIMEOUT": "10s", "FILE_CLEANUP_LEASE": "30s",
	})
	if err != nil || c.FileCleanupPollInterval != 2*time.Second || c.FileCleanupRetryInterval != time.Minute ||
		c.FileCleanupTimeout != 10*time.Second || c.FileCleanupLease != 30*time.Second {
		t.Fatalf("cleanup overrides not applied: %+v, %v", c, err)
	}
	if _, err = load(t, map[string]string{"FILE_CLEANUP_LEASE": "10s"}); err != nil {
		t.Fatalf("lease equal to two timeouts: %v", err)
	}
	for _, tc := range []struct {
		name      string
		env       map[string]string
		wantParam string
	}{
		{"zero poll", map[string]string{"FILE_CLEANUP_POLL_INTERVAL": "0s"}, "FILE_CLEANUP_POLL_INTERVAL"},
		{"negative retry", map[string]string{"FILE_CLEANUP_RETRY_INTERVAL": "-1s"}, "FILE_CLEANUP_RETRY_INTERVAL"},
		{"zero timeout", map[string]string{"FILE_CLEANUP_TIMEOUT": "0s"}, "FILE_CLEANUP_TIMEOUT"},
		{"bad duration", map[string]string{"FILE_CLEANUP_LEASE": "soon"}, "FILE_CLEANUP_LEASE"},
		{"lease shorter than timeout", map[string]string{"FILE_CLEANUP_LEASE": "3s"}, "FILE_CLEANUP_LEASE"},
		{"lease equal timeout", map[string]string{"FILE_CLEANUP_LEASE": "5s"}, "FILE_CLEANUP_LEASE"},
		{"insufficient confirmation budget", map[string]string{"FILE_CLEANUP_LEASE": "6s"}, "FILE_CLEANUP_LEASE"},
		{"timeout doubling overflow", map[string]string{
			"FILE_CLEANUP_TIMEOUT": "1281024h", "FILE_CLEANUP_LEASE": "2562047h",
		}, "FILE_CLEANUP_LEASE"},
		{"zero event ttl", map[string]string{"PROCESSED_EVENT_TTL": "0s"}, "PROCESSED_EVENT_TTL"},
		{"negative purge interval", map[string]string{"PROCESSED_EVENT_PURGE_INTERVAL": "-1s"}, "PROCESSED_EVENT_PURGE_INTERVAL"},
		{"zero sweep interval", map[string]string{"ORPHAN_FILE_SWEEP_INTERVAL": "0s"}, "ORPHAN_FILE_SWEEP_INTERVAL"},
		{"bad sweep interval", map[string]string{"ORPHAN_FILE_SWEEP_INTERVAL": "soon"}, "ORPHAN_FILE_SWEEP_INTERVAL"},
		{"empty sweep interval", map[string]string{"ORPHAN_FILE_SWEEP_INTERVAL": ""}, "ORPHAN_FILE_SWEEP_INTERVAL"},
		{"negative orphan min age", map[string]string{"ORPHAN_FILE_MIN_AGE": "-1h"}, "ORPHAN_FILE_MIN_AGE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, loadErr := load(t, tc.env)
			if loadErr == nil || !strings.Contains(loadErr.Error(), tc.wantParam) {
				t.Fatalf("err = %v, want mentioning %s", loadErr, tc.wantParam)
			}
		})
	}
}

func TestLoadWorkerRestrictions(t *testing.T) {
	cases := []struct {
		name      string
		env       map[string]string
		wantParam string
	}{
		{"zero workers", map[string]string{"WORKER_COUNT": "0"}, "WORKER_COUNT"},
		{"negative workers", map[string]string{"WORKER_COUNT": "-1"}, "WORKER_COUNT"},
		{"bad workers", map[string]string{"WORKER_COUNT": "abc"}, "WORKER_COUNT"},
		{"lease shorter than poll", map[string]string{"WORKER_LEASE": "4s"}, "WORKER_LEASE"},
		{"lease equal poll", map[string]string{"WORKER_LEASE": "5s", "WORKER_POLL_INTERVAL": "5s"}, "WORKER_LEASE"},
		{"zero poll", map[string]string{"WORKER_POLL_INTERVAL": "0s"}, "WORKER_POLL_INTERVAL"},
		{"bad duration", map[string]string{"WORKER_LEASE": "soon"}, "WORKER_LEASE"},
		{"negative mock delay", map[string]string{"MOCK_DELAY": "-1s"}, "MOCK_DELAY"},
		{"zero speech timeout", map[string]string{"SPEECH_TIMEOUT": "0s"}, "SPEECH_TIMEOUT"},
		{"zero llm timeout", map[string]string{"LLM_SUMMARY_TIMEOUT": "0s"}, "LLM_SUMMARY_TIMEOUT"},
		{"zero recovery interval", map[string]string{"RECOVERY_INTERVAL": "0s"}, "RECOVERY_INTERVAL"},
		{"negative recovery interval", map[string]string{"RECOVERY_INTERVAL": "-30s"}, "RECOVERY_INTERVAL"},
		{"bad recovery interval", map[string]string{"RECOVERY_INTERVAL": "often"}, "RECOVERY_INTERVAL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(t, tc.env)
			if err == nil || !strings.Contains(err.Error(), tc.wantParam) {
				t.Fatalf("err = %v, want mentioning %s", err, tc.wantParam)
			}
		})
	}
}

func TestResponseLimitValidation(t *testing.T) {
	c, loadErr := load(t, map[string]string{"MAX_RESPONSE_BYTES": "1234"})
	if loadErr != nil || c.MaxResponseBytes != 1234 {
		t.Fatalf("limit=%d err=%v", c.MaxResponseBytes, loadErr)
	}
	for _, v := range []string{"0", "-1", "invalid", "9223372036854775807"} {
		if _, err := load(
			t,
			map[string]string{"MAX_RESPONSE_BYTES": v},
		); err == nil ||
			!strings.Contains(err.Error(), "MAX_RESPONSE_BYTES") {
			t.Errorf("limit %s: %v", v, err)
		}
	}
}

func TestOrphanSweepSettings(t *testing.T) {
	c, err := load(t, map[string]string{})
	if err != nil || c.OrphanFileSweepInterval != time.Hour || c.OrphanFileMinAge != 24*time.Hour {
		t.Fatalf("defaults: %+v, %v", c, err)
	}
	c, err = load(t, map[string]string{"ORPHAN_FILE_SWEEP_INTERVAL": "10m", "ORPHAN_FILE_MIN_AGE": "2h"})
	if err != nil || c.OrphanFileSweepInterval != 10*time.Minute || c.OrphanFileMinAge != 2*time.Hour {
		t.Fatalf("overrides: %+v, %v", c, err)
	}
	bots := config.Bots{DownloadTimeout: time.Minute, CommandTimeout: 10 * time.Second}
	if err = c.ValidateOrphanSweep(bots); err != nil {
		t.Fatalf("min age above upload budget: %v", err)
	}
	c.OrphanFileMinAge = 100 * time.Second
	if err = c.ValidateOrphanSweep(bots); err != nil {
		t.Fatalf("min age equal to upload budget: %v", err)
	}
	c.OrphanFileMinAge = time.Minute
	if err = c.ValidateOrphanSweep(bots); err == nil || !strings.Contains(err.Error(), "ORPHAN_FILE_MIN_AGE") {
		t.Fatalf("min age below upload budget: %v", err)
	}
}
