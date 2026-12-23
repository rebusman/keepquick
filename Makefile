.PHONY: lint test test-race test-db test-e2e test-integration vuln build migrate-up migrate-down migrate-status compose-up compose-down

# Тестовые наборы: обычные тесты — test-race, интеграционные тесты PostgreSQL — test-db,
# сквозные — test-e2e, оба набора вместе — test-integration, все наборы — test.
TEST_DB_PKGS := ./internal/adapter/postgres ./internal/infra/migrate
TEST_DB_CMD_PKG := ./cmd/keepquick
TEST_DB_CMD_RUN := ^(TestMigrateUpPrintsVersion|TestRunMigrateOnStart|TestRunSweepsOrphanFiles)$
TEST_E2E_PKGS := ./internal/e2e

lint:
	go tool -modfile=tools/golangci-lint.mod golangci-lint run

vuln:
	go tool -modfile=tools/govulncheck.mod govulncheck ./...

# Все тесты: обычные, интеграционные и сквозные (нужен Docker).
test: test-race test-integration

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

# Цели migrate-* требуют DATABASE_URL в окружении; migrate-down откатывает одну версию.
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
