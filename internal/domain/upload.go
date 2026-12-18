package domain

import (
	"bytes"
	"fmt"
)

// UploadPolicy проверяет формат и размер записи до создания встречи.
type UploadPolicy struct {
	formats map[string]struct{}
	maxSize int64
}

// NewUploadPolicy строит политику из конфигурации.
func NewUploadPolicy(formats []string, maxSizeBytes int64) UploadPolicy {
	set := make(map[string]struct{}, len(formats))
	for _, f := range formats {
		set[f] = struct{}{}
	}
	return UploadPolicy{formats: set, maxSize: maxSizeBytes}
}

// MaxSizeBytes возвращает настроенный лимит размера.
func (p UploadPolicy) MaxSizeBytes() int64 {
	return p.maxSize
}

// Validate отклоняет неподдерживаемый формат и превышение объявленного размера.
func (p UploadPolicy) Validate(format string, declaredSize int64) error {
	if _, ok := p.formats[format]; !ok {
		return fmt.Errorf("%w: %s", ErrUnsupportedFormat, format)
	}
	if declaredSize > p.maxSize {
		return fmt.Errorf("%w: limit %d bytes", ErrFileTooLarge, p.maxSize)
	}
	return nil
}

// ContentHeadBytes задаёт число начальных байтов для проверки формата записи.
const ContentHeadBytes = 16

// ValidateContent проверяет соответствие начала записи заявленному формату.
func ValidateContent(format string, head []byte) error {
	if len(head) == 0 {
		return ErrEmptyRecording
	}
	if !contentMatchesFormat(format, head) {
		return fmt.Errorf("%w: %s", ErrContentMismatch, format)
	}
	return nil
}

func contentMatchesFormat(format string, head []byte) bool {
	switch format {
	case "ogg":
		return bytes.HasPrefix(head, []byte("OggS"))
	case "mp3":
		return mp3Signature(head)
	case "wav":
		return bytes.HasPrefix(head, []byte("RIFF")) && len(head) >= 12 && string(head[8:12]) == "WAVE"
	case "m4a":
		return len(head) >= 8 && string(head[4:8]) == "ftyp"
	default:
		return true
	}
}

func mp3Signature(head []byte) bool {
	return bytes.HasPrefix(head, []byte("ID3")) ||
		len(head) >= 2 && head[0] == 0xFF && head[1]&0xE0 == 0xE0
}
