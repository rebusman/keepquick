# KeepQuick

Сервис конспектирования встреч: пользователь отправляет запись через Telegram-бота (интеграция с VK пока в разработке), система асинхронно получает транскрипцию и выжимку, сохраняет их в PostgreSQL и позволяет искать по встречам и задавать вопросы по материалам. Обработка идёт через сменных провайдеров (speech и LLM); тестовый mock-режим проходит полный сценарий без внешних API.

## Быстрый запуск (mock-режим, Docker Compose)

Нужны Docker и токен Telegram-бота (получите у [@BotFather](https://t.me/BotFather); webhook для этого токена должен быть отключён — бот работает через long polling).

```sh
cp .env.example deploy/.env
# задайте TELEGRAM_TOKEN в deploy/.env
docker compose -f deploy/docker-compose.yml up -d --build
```

Или те же действия через make: `make compose-up` (остановка — `make compose-down`, тома сохраняются).

Compose поднимает PostgreSQL 16 и приложение: миграции применяются при старте (`MIGRATE_ON_START=true`), провайдеры — mock, тестовые файлы лежат в `/app/testdata`. Готовность проверяется по `http://127.0.0.1:8081/readyz` (ответ 200). Отправьте боту команду `load testdata/standup.ogg` — встреча дойдёт до статуса «Готово», результат доступен командами `status`, `get`.

Остановка с сохранением данных: `docker compose -f deploy/docker-compose.yml down` (без `-v`). Повторный `up` сохраняет встречи и файлы; миграции повторно не применяются.

## Локальный запуск без compose

Приложение читает только переменные окружения процесса: файл `.env` автоматически не загружается (его использует compose). Поднимите PostgreSQL, задайте переменные и запустите бинарь:

```sh
docker run -d --name keepquick-pg \
  -e POSTGRES_DB=keepquick -e POSTGRES_USER=keepquick -e POSTGRES_PASSWORD=keepquick \
  -p 127.0.0.1:5432:5432 postgres:16-alpine
```

Windows (cmd):

```bat
set DATABASE_URL=postgres://keepquick:keepquick@127.0.0.1:5432/keepquick?sslmode=disable
set TELEGRAM_ENABLED=true
set TELEGRAM_TOKEN=<ваш токен>
set SPEECH_PROVIDER=mock
set LLM_PROVIDER=mock
set TESTDATA_DIR=./testdata
go run ./cmd/keepquick migrate up
go run ./cmd/keepquick
```

PowerShell: `$env:DATABASE_URL="postgres://keepquick:keepquick@127.0.0.1:5432/keepquick?sslmode=disable"` и так далее; Linux/macOS: `export DATABASE_URL=…`. Сборка бинаря: `make build` (результат в `bin/`).

## Конфигурация

Все переменные перечислены в [.env.example](.env.example). Неподходящее значение отклоняется при запуске с именем параметра. Секреты передаются только через окружение и не хранятся в репозитории.

| Группа | Переменные |
|---|---|
| Telegram | `TELEGRAM_ENABLED`, `TELEGRAM_TOKEN` |
| VK (в разработке) | `VK_ENABLED`, `VK_GROUP_TOKEN`, `VK_CALLBACK_SECRET`, `VK_CONFIRMATION_CODE`, `HTTP_ADDR` |
| База данных | `DATABASE_URL`, `DB_QUERY_TIMEOUT`, `MIGRATE_ON_START`, `POSTGRES_PASSWORD` (пароль PostgreSQL в compose), `POSTGRES_PASSWORD_URLENCODED` (тот же пароль в percent-encoding для URI; для простого пароля можно оставить пустым) |
| Провайдеры | `SPEECH_PROVIDER` (`mock`, `yandex`; `openai` — запланирован, в текущей сборке отклоняется при запуске с именем параметра), `LLM_PROVIDER` (`mock`, `openai`), `MOCK_DELAY`, `TESTDATA_DIR` |
| Speech | `SPEECH_TIMEOUT`, `SPEECH_POLL_INTERVAL`, `SPEECH_MAX_WAIT`, `SPEECH_MODEL`, `SPEECH_YANDEX_API_KEY`, `SPEECH_YANDEX_FOLDER_ID` |
| LLM | `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `LLM_SUMMARY_TIMEOUT`, `LLM_CHAT_TIMEOUT`, `LLM_CONTEXT_CHARS`, `LLM_CHUNK_CHARS`, `LLM_MAX_CALLS` |
| Файлы и загрузка | `FILESTORE_LOCAL_DIR`, `MAX_FILE_SIZE_MB`, `UPLOAD_FORMATS`, `DOWNLOAD_TIMEOUT`, `COMMAND_TIMEOUT`, `SEND_TIMEOUT`, `MAX_RESPONSE_BYTES` (предел JSON-ответа в байтах, по умолчанию 8 МиБ) |
| Воркер и повторы | `WORKER_COUNT`, `WORKER_POLL_INTERVAL`, `WORKER_LEASE`, `RETRY_MAX_ATTEMPTS`, `RETRY_BASE_DELAY`, `RETRY_MAX_DELAY`, `RECOVERY_INTERVAL`, `RECOVERY_MAX_RETURNS`, `NOTIFY_TIMEOUT`, `SHUTDOWN_TIMEOUT` |
| Очистка файлов | `FILE_CLEANUP_POLL_INTERVAL`, `FILE_CLEANUP_RETRY_INTERVAL`, `FILE_CLEANUP_TIMEOUT`, `FILE_CLEANUP_LEASE` |
| Реестр обработанных событий | `PROCESSED_EVENT_TTL` (по умолчанию 168h), `PROCESSED_EVENT_PURGE_INTERVAL` (1h) |
| Сверка осиротевших файлов | `ORPHAN_FILE_SWEEP_INTERVAL` (по умолчанию 1h), `ORPHAN_FILE_MIN_AGE` (24h; не меньше `DOWNLOAD_TIMEOUT + COMMAND_TIMEOUT + LLM_CHAT_TIMEOUT`) |
| Диагностика | `OPS_ADDR`, `QUEUE_STATS_INTERVAL`, `LOG_LEVEL`, `SEARCH_LIMIT` |

`TESTDATA_DIR` и формат `txt` в `UPLOAD_FORMATS` допустимы только при mock-провайдерах. Хотя бы один транспорт должен быть включён.

## Подключение Telegram и VK

- **Telegram**: создайте бота через BotFather, отключите webhook, передайте токен в `TELEGRAM_TOKEN` и включите `TELEGRAM_ENABLED=true`. Бот использует long polling, публичный адрес не нужен.
  Если в логах появился `update_too_large`, даже одно обновление превышает `MAX_RESPONSE_BYTES`. Бот оставляет его неподтверждённым и повторяет запрос с паузой. Чтобы возобновить обработку очереди, увеличьте лимит и перезапустите бота.
- **VK (интеграция пока в разработке)**: предусмотрено подключение через Callback API (`message_new`) и публичный HTTPS-маршрут к `/vk/callback` на `HTTP_ADDR`; параметры `VK_ENABLED`, `VK_GROUP_TOKEN`, `VK_CALLBACK_SECRET`, `VK_CONFIRMATION_CODE` уже зарезервированы. VK не включён в compose: ему нужен публичный callback сервер.

## Миграции

Миграции встроены в бинарь (goose, каталог `migrations/`), внешний инструмент не нужен:

```sh
go run ./cmd/keepquick migrate up      # применить все недостающие, вывести версию
go run ./cmd/keepquick migrate down    # откатить ровно одну последнюю миграцию
go run ./cmd/keepquick migrate status  # список миграций с отметкой применённых
```

Подкоманде нужны только `DATABASE_URL` и `DB_QUERY_TIMEOUT`; токены ботов не требуются, транспорты и воркер не запускаются. Те же действия через make: `make migrate-up`, `make migrate-down`, `make migrate-status`. Откат миграции `0002` отклоняется, пока в очереди `file_cleanup_jobs` есть задания: дождитесь завершения очистки.

При `MIGRATE_ON_START=true` недостающие миграции применяются до запуска транспортов, воркера и диагностики; ошибка миграции завершает процесс. По умолчанию флаг выключен: приложение схему не изменяет и не сверяет — применяйте миграции командой перед запуском новой версии. Одновременный старт нескольких экземпляров безопасен: каждая миграция применяется ровно один раз.

## Диагностика

На отдельном `OPS_ADDR` (по умолчанию `127.0.0.1:8081`) доступны GET/HEAD `/healthz`, `/readyz`, `/metrics`. Liveness не проверяет зависимости; readiness проверяет БД и свежесть тика диспетчера. **Ops-листенер не имеет аутентификации**: не публикуйте его наружу; в compose порт привязан к `127.0.0.1`. `LOG_LEVEL` (`debug`, `info`, `warn`, `error`) фильтрует JSON-логи; секреты и пользовательские тексты в логи не попадают.

## Проверки

```sh
make lint             # golangci-lint через tools-модуль
make test             # все тесты: обычные + интеграционные + сквозные (нужен Docker)
make test-race        # обычные тесты с детектором гонок (Docker не нужен)
make test-db          # интеграционные тесты PostgreSQL, включая миграции командного пакета (нужен Docker)
make test-e2e         # сквозные сценарии (нужен Docker)
make test-integration # test-db и test-e2e вместе; обычные тесты не повторяются
make vuln             # govulncheck (нужна сеть)
```

`make test-race` выполняет обычные тесты без Docker. Интеграционные и сквозные тесты сами поднимают PostgreSQL 16 через testcontainers, поэтому для `test-db`, `test-e2e`, `test-integration` и `test` нужен Docker. Сквозные тесты должны быть в пакете `internal/e2e`.

Если make недоступен, выполняйте команды целей напрямую (см. [Makefile](Makefile)).

CI (`.github/workflows/ci.yaml`) на каждый push и pull request запускает `lint`, `test-race`, `test-integration`, `vuln`, сборку и проверку конфигурации провайдеров и сборку Docker-образа.

## Известные ограничения

- **Отправка в Speech API — at-least-once.** Между успешным `Submit` и сохранением идентификатора операции есть окно: если процесс упадёт именно в нём, после восстановления задача отправит файл провайдеру повторно. Ключ идемпотентности Yandex SpeechKit не используется. После сохранения идентификатора операции файл повторно не отправляется: задача только опрашивает результат.
- **Выжимки частей не сохраняются.** Длинная транскрипция суммаризируется по частям (`LLM_CHUNK_CHARS`), промежуточные выжимки живут только в памяти шага. Если шаг завершился ошибкой и задача повторяется, все части обрабатываются заново, и вызовы LLM оплачиваются повторно. Верхнюю границу задаёт `LLM_MAX_CALLS` на каждую попытку, всего — `RETRY_MAX_ATTEMPTS` попыток.
- **Память при распознавании в Yandex SpeechKit.** Файл целиком читается в память и кодируется в Base64 для `recognizeFileAsync`, поэтому пик на один вызов — порядка 3–4 × размер файла (исходные байты, Base64 внутри `json.Marshal` и итоговое тело запроса; при `MAX_FILE_SIZE_MB=20` до 75–80 МиБ), умноженный на число параллельных задач `WORKER_COUNT`. Выбирайте `MAX_FILE_SIZE_MB` и `WORKER_COUNT` с учётом доступной памяти.
- **Команды VK — at-least-once, пока ответ не сохранён.** Текстовая команда резервируется по `event_id`, а её ответ сохраняется в `processed_events`. Повторная доставка не выполняет команду заново, а отправляет сохранённый ответ с теми же `random_id`, поэтому VK не дублирует уже доставленные сообщения. Пока резервирование не завершено (команда ещё выполняется или её ответ не сохранился), callback отвечает ошибкой, и VK повторяет событие позже. Если процесс остановился после резервирования до выполнения или до сохранения ответа либо сохранить ответ не удалось из-за ошибки БД, резервирование устаревает, и повторная доставка выполняет команду заново — возможны повторные побочные эффекты и платные вызовы LLM. Ответ сохраняется только для текущего резервирования: если аренду успела перезахватить другая доставка, запоздавший исполнитель не может записать устаревший результат — сохранение отклоняется, и callback просит повторить событие. При временном сбое отправки ответа callback тоже отвечает ошибкой: VK повторяет событие, и повторная доставка заново отправляет сохранённый ответ. Постоянные отказы доставки (например, пользователь заблокировал бота или недействителен токен группы) подтверждаются, чтобы VK не повторял событие напрасно. Повторная отправка ответа с файлом загружает документ заново: дубль сообщения VK не доставляет, но лишний документ остаётся в документах сообщества. Загрузки (`load` и голосовые сообщения) защищены отдельно, реестром событий встреч.

## Сценарий демонстрации

Проверьте следующие шаги:

1. Запустить принятую сборку по README. В Telegram отправить запись, получить ID, показать `status`, уведомление и `get`.
2. Найти встречу через `find`, задать вопрос через `chat` и открыть встречу по ID источника. Изоляцию данных проверить под другим пользователем; сценарий с VK — после завершения интеграции.
3. На подготовленных примерах показать `failed` и `retry`, затем остановку при обработке и восстановление. Переключить провайдеров конфигурацией и обработать короткую реальную запись.
4. Предъявить результаты T15 для fencing, параллелизма, замеров и race-тестов.

Команды бота: `start`, `help`, `load`, `list`, `status`, `get`, `find`, `chat`, `retry`, `delete` (необязательный префикс `/`). В mock-режиме подготовленные транскрипции выбираются по исходному имени файла из `testdata/`; файлы `fail_*` имитируют ошибки провайдера.

 |

## Вектор развития

Temporal, автоматический fallback между провайдерами, векторный поиск, S3, групповые чаты, файлы больше лимита Telegram, VK callback сервер, трейсинг.