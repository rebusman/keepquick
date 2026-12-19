package usecase

import (
	"errors"
	"time"
)

// ErrUnavailable — провайдер временно недоступен; единый формат ошибок клиентов.
var ErrUnavailable = errors.New("provider unavailable")

// ErrInvalidResponse означает нарушение контракта ответа провайдера.
var ErrInvalidResponse = errors.New("invalid provider response")

// Ошибки провайдера, которые сценарий использует для выбора повтора.
var (
	ErrProviderTimeout       = errors.New("provider timeout")
	ErrUnsupportedInput      = errors.New("unsupported provider input")
	ErrProviderConfig        = errors.New("provider rejected request: check endpoint and configuration")
	ErrRateLimited           = errors.New("provider rate limited")
	ErrProviderAuth          = errors.New("provider authentication failed")
	ErrSpeechOperationFailed = errors.New("speech operation failed")
)

// RateLimitError сохраняет указание провайдера о времени следующей попытки.
type RateLimitError struct {
	Delay time.Duration
	Until time.Time
}

// Error возвращает общий текст ошибки ограничения частоты.
func (e RateLimitError) Error() string { return ErrRateLimited.Error() }

// Unwrap возвращает ErrRateLimited для errors.Is.
func (e RateLimitError) Unwrap() error { return ErrRateLimited }
