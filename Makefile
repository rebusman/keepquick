.PHONY: lint test-race test-db test-e2e test-integration test-composition vuln build migrate-up migrate-down migrate-status compose-up compose-down

TEST_DB_PKGS := ./internal/adapter/postgres ./internal/infra/migrate
TEST_DB_CMD_PKG := ./cmd/keepquick
TEST_DB_CMD_RUN := ^(TestMigrateUpPrintsVersion|TestRunMigrateOnStart)$
TEST_E2E_PKGS := ./internal/e2e

# Печать переменной средствами Make: $(info) не вызывает shell, поэтому работает
# и в нативном Make для Windows, где echo искажает | и $ в значениях.
print-%:
	$(info $($*))

lint:
	go tool -modfile=tools/golangci-lint.mod golangci-lint run

vuln:
	go tool -modfile=tools/govulncheck.mod govulncheck ./...



test-race:
	go test -race ./...

# Нужен Docker: тесты сами поднимают PostgreSQL (testcontainers).
test-db:
	go test -tags integration -race $(TEST_DB_PKGS)
	go test -tags integration -race -run '$(TEST_DB_CMD_RUN)' $(TEST_DB_CMD_PKG)

test-e2e:
	go test -tags integration -race $(TEST_E2E_PKGS)

# Общий запуск обоих наборов; обычные тесты здесь не повторяются (их запускает test-race).
test-integration: test-db test-e2e

ifeq ($(OS),Windows_NT)
BIN := bin/keepquick.exe
else
BIN := bin/keepquick
endif

build:
	go build -o $(BIN) ./cmd/keepquick

# migrate-* требуют DATABASE_URL в окружении; migrate-down откатывает одну версию.
migrate-up:
	go run ./cmd/keepquick migrate up

migrate-down:
	go run ./cmd/keepquick migrate down

migrate-status:
	go run ./cmd/keepquick migrate status

compose-up:
	docker compose -f deploy/docker-compose.yml up -d --build

compose-down:
	docker compose -f deploy/docker-compose.yml down

