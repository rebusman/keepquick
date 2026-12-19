// Package mock — тестовый speech-клиент: подготовленная транскрипция по исходному имени.
package mock

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

// Provider и Model, сохраняемые в результате тестового клиента.
const (
	Provider = "mock"
	Model    = "mock"
)

const defaultTranscript = "Тестовая транскрипция встречи. Обсудили план работ и сроки."

// Client выбирает подготовленную транскрипцию по исходному имени файла и имитирует задержку и ошибки.
type Client struct {
	dir   string
	delay time.Duration

	mu  sync.Mutex
	seq int64
	ops map[string]domain.Transcript
}

// New собирает тестовый клиент: каталог подготовленных транскрипций и задержка ответа.
func New(dir string, delay time.Duration) *Client {
	return &Client{dir: dir, delay: delay, ops: make(map[string]domain.Transcript)}
}

// Submit выбирает транскрипцию по исходному имени и возвращает сразу завершённую операцию.
func (c *Client) Submit(ctx context.Context, f domain.AudioRef) (usecase.SpeechOperation, error) {
	if err := wait(ctx, c.delay); err != nil {
		return usecase.SpeechOperation{}, err
	}
	if strings.HasPrefix(f.SourceName, "fail_") {
		return usecase.SpeechOperation{}, fmt.Errorf("%w: mock fail file %q", usecase.ErrUnavailable, f.SourceName)
	}
	text, err := c.transcriptFor(f.SourceName)
	if err != nil {
		return usecase.SpeechOperation{}, err
	}
	c.mu.Lock()
	c.seq++
	id := fmt.Sprintf("mock-op-%d", c.seq)
	c.ops[id] = domain.Transcript{Text: text, Language: "ru", Provider: Provider, Model: Model}
	c.mu.Unlock()
	return usecase.SpeechOperation{ID: id, Completed: true}, nil
}

// Result возвращает подготовленную транскрипцию операции и освобождает её: повторное чтение
// той же операции возвращает неизвестную операцию.
func (c *Client) Result(_ context.Context, op string) (domain.Transcript, error) {
	c.mu.Lock()
	t, ok := c.ops[op]
	delete(c.ops, op)
	c.mu.Unlock()
	if !ok {
		return domain.Transcript{}, fmt.Errorf("%w: unknown operation %q", usecase.ErrUnavailable, op)
	}
	return t, nil
}

// transcriptFor читает <dir>/<base>.txt; пустое имя или отсутствующий файл дают транскрипцию по
// умолчанию, пустой файл — пустой текст.
func (c *Client) transcriptFor(sourceName string) (string, error) {
	if sourceName == "" || c.dir == "" {
		return defaultTranscript, nil
	}
	base := strings.TrimSuffix(filepath.Base(sourceName), filepath.Ext(sourceName))
	data, err := os.ReadFile(filepath.Join(c.dir, base+".txt"))
	if os.IsNotExist(err) {
		return defaultTranscript, nil
	}
	if err != nil {
		return "", fmt.Errorf("mock speech: read transcript: %w", err)
	}
	return string(data), nil
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("mock speech: %w", err)
		}
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("mock speech: %w", ctx.Err())
	case <-t.C:
		return nil
	}
}

var _ usecase.SpeechRecognizer = (*Client)(nil)
