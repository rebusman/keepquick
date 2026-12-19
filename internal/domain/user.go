package domain

import "time"

// Platform — платформа, через которую обращается пользователь.
type Platform string

// Поддерживаемые платформы.
const (
	PlatformTelegram Platform = "telegram"
	PlatformVK       Platform = "vk"
)

// User — владелец встреч, однозначно определяемый парой платформа + внешний ID.
type User struct {
	ID         int64
	Platform   Platform
	ExternalID string
	CreatedAt  time.Time
}
