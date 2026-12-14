package usecase

import (
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	httpBadRequest          = 400
	httpUnauthorized        = 401
	httpForbidden           = 403
	httpRequestTimeout      = 408
	httpContentTooLarge     = 413
	httpUnsupportedMedia    = 415
	httpUnprocessableEntity = 422
	httpTooManyRequests     = 429
)

// ClassifyHTTPError переводит код ответа провайдера и Retry-After в контракт очереди.
func ClassifyHTTPError(status int, retryAfter string) error {
	switch status {
	case httpTooManyRequests:
		return parseRetryAfter(retryAfter)
	case httpRequestTimeout:
		return ErrProviderTimeout
	case httpUnauthorized, httpForbidden:
		return ErrProviderAuth
	case httpBadRequest, httpContentTooLarge, httpUnsupportedMedia, httpUnprocessableEntity:
		return ErrUnsupportedInput
	default:
		return ErrUnavailable
	}
}

// ClassifyBodyError классифицирует сбой чтения или разбора тела ответа с кодом 200: дедлайн или
// таймаут сети — повторяемый timeout, отмена сохраняется для ветки остановки,
// остальное — невалидный ответ.
func ClassifyBodyError(err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	if netErr, ok := errors.AsType[net.Error](err); errors.Is(err, context.DeadlineExceeded) || ok && netErr.Timeout() {
		return ErrProviderTimeout
	}
	return ErrInvalidResponse
}

func parseRetryAfter(header string) RateLimitError {
	value := strings.TrimSpace(header)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		seconds = min(seconds, math.MaxInt64/uint64(time.Second))
		return RateLimitError{Delay: time.Duration(seconds) * time.Second}
	}
	for _, layout := range []string{"Mon, 02 Jan 2006 15:04:05 GMT", time.RFC850, time.ANSIC} {
		if until, err := time.Parse(layout, value); err == nil {
			return RateLimitError{Until: until}
		}
	}
	return RateLimitError{}
}
