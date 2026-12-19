package domain

import "time"

// RetryPolicy ограничивает число попыток и интервал экспоненциального повтора.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// CanRetry проверяет лимит после очередной неудачной попытки.
func (p RetryPolicy) CanRetry(attempts int) bool {
	return attempts < p.MaxAttempts
}

// Delay вычисляет backoff. jitter в диапазоне от 0 до 1 меняет задержку на ±20%.
func (p RetryPolicy) Delay(attempts int, jitter float64) time.Duration {
	delay := min(p.BaseDelay, p.MaxDelay)
	for range attempts {
		if delay > p.MaxDelay-delay {
			delay = p.MaxDelay
			break
		}
		delay *= 2
	}
	const minFactor, jitterRange = 0.8, 0.4
	factor := minFactor + jitterRange*max(0, min(1, jitter))
	scaled := float64(delay) * factor
	if scaled >= float64(p.MaxDelay) {
		return p.MaxDelay
	}
	return time.Duration(scaled)
}
