package config

import (
	"net"
	"strconv"
	"time"
)

func loadDiagnostics(c *Config, lookup func(string) (string, bool)) error {
	if value, ok := lookup("OPS_ADDR"); ok {
		_, port, err := net.SplitHostPort(value)
		if err != nil {
			return invalid("OPS_ADDR", "config: OPS_ADDR must be a host:port address")
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return invalid("OPS_ADDR", "config: OPS_ADDR must have a port between 1 and 65535")
		}
		c.OpsAddr = value
	}
	if value, ok := lookup("QUEUE_STATS_INTERVAL"); ok {
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			return invalid("QUEUE_STATS_INTERVAL", "config: QUEUE_STATS_INTERVAL must be a positive duration")
		}
		c.QueueStatsInterval = d
	}
	if value, ok := lookup("LOG_LEVEL"); ok {
		switch value {
		case "debug", "info", "warn", "error":
			c.LogLevel = value
		default:
			return invalid("LOG_LEVEL", "config: LOG_LEVEL must be debug, info, warn or error")
		}
	}
	return nil
}
