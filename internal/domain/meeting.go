package domain

import "time"

// AudioRef — ссылка на файл встречи для speech-клиента: системный ключ и исходное имя.
type AudioRef struct {
	Key        string
	SourceName string
	Format     string
	Size       int64
}

// Meeting — запись встречи, принадлежащая владельцу.
type Meeting struct {
	ID            int64
	UserID        int64
	Title         string
	FileKey       string
	SourceName    string
	MIME          string
	SizeBytes     int64
	SourceEventID string
	CreatedAt     time.Time
}
