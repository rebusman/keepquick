package domain

import "time"

// JobStatus — статус задачи обработки (раздел 5 спецификации).
type JobStatus string

// Статусы задачи обработки (раздел 5 спецификации).
const (
	StatusCreated     JobStatus = "created"
	StatusProcessing  JobStatus = "processing"
	StatusTranscribed JobStatus = "transcribed"
	StatusSummarized  JobStatus = "summarized"
	StatusCompleted   JobStatus = "completed"
	StatusFailed      JobStatus = "failed"
)

// Job — задача обработки встречи.
type Job struct {
	ID                int64
	MeetingID         int64
	Status            JobStatus
	ClaimID           int64
	Attempts          int
	SpeechOperationID string
	SpeechDeadlineAt  time.Time
}

// CanTransition сообщает, допустим ли переход from → to диаграммой статусов.
func CanTransition(from, to JobStatus) bool {
	switch from {
	case StatusCreated:
		return to == StatusProcessing
	case StatusProcessing:
		return to == StatusTranscribed || to == StatusCreated || to == StatusFailed
	case StatusTranscribed:
		return to == StatusSummarized || to == StatusCreated || to == StatusFailed
	case StatusSummarized:
		return to == StatusCompleted || to == StatusCreated || to == StatusFailed
	case StatusFailed:
		return to == StatusCreated
	case StatusCompleted:
		return false
	default:
		return false
	}
}

// Step — следующий шаг пайплайна обработки.
type Step int

// Шаги пайплайна: распознавание, суммаризация, завершение.
const (
	StepRecognize Step = iota
	StepSummarize
	StepComplete
)

// NextStep выбирает шаг по сохранённым данным: при наличии транскрипции распознавание не повторяется.
func NextStep(transcriptSaved, summarySaved bool) Step {
	switch {
	case !transcriptSaved:
		return StepRecognize
	case !summarySaved:
		return StepSummarize
	default:
		return StepComplete
	}
}
