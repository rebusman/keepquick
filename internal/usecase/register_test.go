//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете, внешний тест импортировал бы usecase.
package usecase

import (
	"context"
	"testing"

	"keepquick/internal/domain"
)

type fakeUserRepo struct {
	users  map[string]domain.User
	nextID int64
}

func newFakeUserRepo() *fakeUserRepo {
	return &fakeUserRepo{users: map[string]domain.User{}}
}

func (f *fakeUserRepo) GetOrCreate(
	_ context.Context,
	platform domain.Platform,
	externalID string,
) (domain.User, error) {
	key := string(platform) + "|" + externalID
	if u, ok := f.users[key]; ok {
		return u, nil
	}
	f.nextID++
	u := domain.User{ID: f.nextID, Platform: platform, ExternalID: externalID}
	f.users[key] = u
	return u, nil
}

func TestRegisterUser(t *testing.T) {
	repo := newFakeUserRepo()
	uc := NewUserUseCase(repo, nil)
	ctx := context.Background()

	first, err := uc.RegisterUser(ctx, domain.PlatformTelegram, "42")
	if err != nil {
		t.Fatalf("first contact: %v", err)
	}
	if first.ID == 0 {
		t.Fatal("first contact must create a user with ID")
	}

	again, err := uc.RegisterUser(ctx, domain.PlatformTelegram, "42")
	if err != nil {
		t.Fatalf("repeat contact: %v", err)
	}
	if again.ID != first.ID {
		t.Fatalf("repeat created duplicate: %d != %d", again.ID, first.ID)
	}
	if len(repo.users) != 1 {
		t.Fatalf("repeat must not create a second user, have %d", len(repo.users))
	}

	otherPlatform, err := uc.RegisterUser(ctx, domain.PlatformVK, "42")
	if err != nil {
		t.Fatalf("vk contact: %v", err)
	}
	if otherPlatform.ID == first.ID {
		t.Fatal("same external ID on different platform must be a different user")
	}
	if len(repo.users) != 2 {
		t.Fatalf("expected two users, have %d", len(repo.users))
	}
}
