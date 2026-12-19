package usecase

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	httpBadRequest            = 400
	httpUnauthorized          = 401
	httpForbidden             = 403
	httpRequestTimeout        = 408
	httpRequestEntityTooLarge = 413
	httpUnsupportedMediaType  = 415
	httpUnprocessableEntity   = 422
	httpTooEarly              = 425
	httpTooManyRequests       = 429
	httpServerError           = 500
)

// ClassifyHTTPError переводит код ответа провайдера и Retry-After в контракт очереди:
// 413/415/422 — неверные входные данные, прочие 4xx — проблема конфигурации.
func ClassifyHTTPError(status int, retryAfter string) error {
	switch status {
	case httpTooManyRequests:
		return parseRetryAfter(retryAfter)
	case httpRequestTimeout:
		return ErrProviderTimeout
	case httpUnauthorized, httpForbidden:
		return ErrProviderAuth
	case httpRequestEntityTooLarge, httpUnsupportedMediaType, httpUnprocessableEntity:
		return ErrUnsupportedInput
	default:
		if status >= httpBadRequest && status < httpServerError && status != httpTooEarly {
			return ErrProviderConfig
		}
		return ErrUnavailable
	}
}

// ClassifyBodyError классифицирует сбой чтения или разбора тела ответа с кодом 200: дедлайн или
// таймаут сети — повторяемый timeout, отмена сохраняется для ветки остановки,
// остальное — невалидный ответ.
func ClassifyBodyError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, ErrResponseTooLarge) {
		return err
	}
	if netErr, ok := errors.AsType[net.Error](err); errors.Is(err, context.DeadlineExceeded) || ok && netErr.Timeout() {
		return ErrProviderTimeout
	}
	return ErrInvalidResponse
}

// DefaultMaxResponseBytes задаёт предел размера ответа провайдера по умолчанию.
const DefaultMaxResponseBytes = 8 << 20

// ErrResponseTooLarge означает, что ответ провайдера превысил лимит размера.
var ErrResponseTooLarge = fmt.Errorf("response too large: %w", ErrInvalidResponse)

type limitedReader struct {
	r    io.Reader
	left int64
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.left < 0 {
		return 0, ErrResponseTooLarge
	}
	if int64(len(p)) > l.left {
		p = p[:l.left+1]
	}
	n, err := l.r.Read(p)
	l.left -= int64(n)
	if l.left < 0 {
		return n - 1, ErrResponseTooLarge
	}
	if err == io.EOF {
		return n, io.EOF
	}
	if err != nil {
		return n, fmt.Errorf("read provider response: %w", err)
	}
	return n, nil
}

// LimitResponse ограничивает чтение ответа и сообщает о превышении лимита через ErrResponseTooLarge.
func LimitResponse(r io.Reader, limit int64) io.Reader {
	if limit <= 0 {
		limit = DefaultMaxResponseBytes
	}
	return &limitedReader{r: r, left: limit}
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
