package config_test

import (
	"strings"
	"testing"
	"time"
)

func TestDiagnosticsSettings(t *testing.T) {
	c, err := load(t, nil)
	if err != nil || c.OpsAddr != "127.0.0.1:8081" || c.QueueStatsInterval != 15*time.Second || c.LogLevel != "info" {
		t.Fatalf("defaults: %+v, %v", c, err)
	}
	for _, level := range []string{"debug", "info", "warn", "error"} {
		c, err = load(t, map[string]string{
			"OPS_ADDR": "0.0.0.0:9000", "QUEUE_STATS_INTERVAL": "2s", "LOG_LEVEL": level,
		})
		if err != nil || c.OpsAddr != "0.0.0.0:9000" || c.QueueStatsInterval != 2*time.Second || c.LogLevel != level {
			t.Fatalf("overrides: %+v, %v", c, err)
		}
	}
	for key, values := range map[string][]string{
		"OPS_ADDR":             {"", "broken", "127.0.0.1:abc", ":65536", ":0"},
		"QUEUE_STATS_INTERVAL": {"", "0s", "-1s", "bad"},
		"LOG_LEVEL":            {"", "trace"},
	} {
		for _, value := range values {
			_, err = load(t, map[string]string{key: value})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("%s=%q: %v", key, value, err)
			}
		}
	}
}
