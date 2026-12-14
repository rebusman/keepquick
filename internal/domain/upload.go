package domain

import "fmt"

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
