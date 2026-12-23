package domain

// CleanupJob — задание устойчивой очистки аудиофайла удалённой встречи.
type CleanupJob struct {
	ID        int64
	MeetingID int64
	FileKey   string
	ClaimID   int64
}
