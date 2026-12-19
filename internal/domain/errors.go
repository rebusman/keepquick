package domain

import "errors"

// Sentinel-ошибки домена классифицируются через errors.Is.
var (
	ErrUnsupportedFormat = errors.New("unsupported format")
	ErrFileTooLarge      = errors.New("file too large")
	ErrFileNotFound      = errors.New("file not found")
	ErrEmptyRecording    = errors.New("empty recording")
	ErrContentMismatch   = errors.New("recording content does not match the declared format")
	ErrNotFound          = errors.New("not found")
	ErrEventDeleted      = errors.New("event already processed and meeting deleted")
	ErrInvalidSummary    = errors.New("invalid summary structure")
	ErrInvalidTransition = errors.New("invalid status transition")
	ErrLeaseLost         = errors.New("lease lost")
	// ErrTranscriptTooLong — транскрипция за пределами лимита вызовов LLM.
	ErrTranscriptTooLong = errors.New("transcript too long")
)

// TranscriptTooLongCode — безопасная причина failed для транскрипции за пределами лимита вызовов LLM.
const TranscriptTooLongCode = "transcript_too_long"

// DuplicateEventError сообщает, что событие владельца уже принято, и несёт ID существующей встречи.
type DuplicateEventError struct {
	MeetingID int64
}

// Error возвращает фиксированный текст ошибки без идентификатора события.
func (e *DuplicateEventError) Error() string {
	return "duplicate source event"
}
