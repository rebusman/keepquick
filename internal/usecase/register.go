package usecase

import (
	"context"
	"fmt"
	"log/slog"

	"keepquick/internal/domain"
)

// UserUseCase разрешает владельца по аккаунту платформы.
type UserUseCase struct {
	users  UserRepository
	logger *slog.Logger
}

// NewUserUseCase собирает сценарий регистрации.
func NewUserUseCase(users UserRepository, logger *slog.Logger) *UserUseCase {
	return &UserUseCase{users: users, logger: logger}
}

// RegisterUser создаёт пользователя при первом обращении и возвращает существующего при повторном.
func (uc *UserUseCase) RegisterUser(
	ctx context.Context,
	platform domain.Platform,
	externalID string,
) (domain.User, error) {
	user, err := uc.users.GetOrCreate(ctx, platform, externalID)
	if err != nil {
		if uc.logger != nil {
			uc.logger.ErrorContext(ctx, "registration failed", "error_code", "database_failed")
		}
		return domain.User{}, fmt.Errorf("register user: %w", err)
	}
	if uc.logger != nil {
		uc.logger.InfoContext(ctx, "user registered", "component", "registration", "user_id", user.ID)
	}
	return user, nil
}
