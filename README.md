# Payments Service — асинхронный процессинг платежей

Тестовое задание: микросервис принимает запросы на оплату, асинхронно обрабатывает их
через эмуляцию внешнего платёжного шлюза и уведомляет клиента по webhook.

Исходное задание: [docs/test_task.pdf](docs/test_task.pdf).

Реализовано на **FastAPI + Pydantic v2 + SQLAlchemy 2.0 (async) + PostgreSQL + RabbitMQ
(FastStream) + Alembic + Docker Compose**, с Outbox pattern, идемпотентностью, retry
и Dead Letter Queue.

---

## Содержание

- [Быстрый старт](#быстрый-старт)
- [Архитектура](#архитектура)
- [API](#api)
- [Проверка сценариев](#проверка-сценариев)
- [Как устроено](#как-устроено)
- [Конфигурация](#конфигурация)
- [Разработка](#разработка)
- [Структура проекта](#структура-проекта)
- [Принятые допущения и ограничения](#принятые-допущения-и-ограничения)

---

## Быстрый старт

Требуется Docker с плагином Compose.

```bash
docker compose up --build -d
```

Поднимутся 4 сервиса:

| Сервис     | Назначение                              | Порт(ы)          |
|------------|-----------------------------------------|------------------|
| `postgres` | База данных                             | `5432`           |
| `rabbitmq` | Брокер + management UI                  | `5672`, `15672`  |
| `api`      | FastAPI, миграции Alembic, outbox relay | `8000`           |
| `consumer` | FastStream consumer                     | —                |

Дождитесь статуса `healthy`:

```bash
docker compose ps
```

API: http://localhost:8000  
Swagger UI: http://localhost:8000/docs (нажмите **Authorize** и введите API-ключ)  
RabbitMQ management: http://localhost:15672 (guest / guest)

API-ключ по умолчанию: `local-dev-api-key`. Меняется переменной `API_KEY`.

---

## Архитектура

```
Client ──POST /api/v1/payments──► FastAPI
                                   │ одна транзакция:
                                   │ INSERT payment
                                   │ INSERT outbox(payment.created)
                                   ▼
                               PostgreSQL
                                   ▲
Outbox relay (фоновая задача в api)│
  SELECT ... FOR UPDATE SKIP LOCKED│
  publish + publisher confirm      │
                                   ▼
                    RabbitMQ exchange `payments` (direct)
                                   │ routing key: payments.new
                                   ▼
                           queue `payments.new`
                                   │
                                   ▼
                     Consumer (FastStream, один обработчик)
                       ├─ загрузить платёж (SELECT ... FOR UPDATE)
                       ├─ если pending: эмуляция шлюза 2–5 сек, 90% успех
                       ├─ статус succeeded/failed + processed_at
                       └─ webhook: 3 попытки с backoff 1s / 2s
                            ├─ успех → ack
                            └─ ошибка → retry-очередь TTL 2s / 4s → payments.new
                                          после 3 попыток → payments.dlq
```

Топология RabbitMQ:

- exchange `payments` (direct) → queue `payments.new` (routing key `payments.new`);
- `payments.new.retry.1` — TTL 2 сек, DLX обратно в `payments.new`;
- `payments.new.retry.2` — TTL 4 сек, DLX обратно в `payments.new`;
- exchange `payments.dlx` (direct) → `payments.dlq` (routing key `payments.failed`);
- у основной очереди тоже настроен DLX: любое необработанное исключение минует retry
  и попадает в DLQ (страховка).

---

## API

Все бизнес-эндпоинты требуют заголовок `X-API-Key`.

### Создание платежа

```
POST /api/v1/payments
X-API-Key: <ключ>
Idempotency-Key: <уникальный ключ>
Content-Type: application/json
```

```json
{
  "amount": "150.00",
  "currency": "RUB",
  "description": "Оплата заказа 42",
  "metadata": {"order_id": "42"},
  "webhook_url": "http://host.docker.internal:9000/webhook"
}
```

- `amount` — decimal > 0, не более 2 знаков после запятой;
- `currency` — `RUB`, `USD`, `EUR`;
- `description` — опционально, до 1024 символов;
- `metadata` — произвольный JSON-объект;
- `webhook_url` — только `http`/`https`.

Ответ — `202 Accepted`:

```json
{
  "payment_id": "5e4ec52d-875b-4ca8-ac33-bd23e7f04dc3",
  "status": "pending",
  "created_at": "2026-12-13T06:43:37.235968Z"
}
```

Повторный запрос с тем же `Idempotency-Key` и тем же телом вернёт **тот же платёж**
и заголовок `Idempotency-Replayed: true` (новый платёж и outbox-событие не создаются).

Если тот же ключ прислан с другим телом — `409 Conflict`.

### Получение платежа

```
GET /api/v1/payments/{payment_id}
X-API-Key: <ключ>
```

```json
{
  "payment_id": "5e4ec52d-875b-4ca8-ac33-bd23e7f04dc3",
  "amount": "77.77",
  "currency": "EUR",
  "description": "Docker e2e",
  "metadata": {"source": "compose"},
  "status": "succeeded",
  "webhook_url": "http://host.docker.internal:9000/hook",
  "created_at": "2026-12-13T06:43:37.235968Z",
  "processed_at": "2026-12-13T06:43:42.584711Z"
}
```

`404` — платёж не найден, `401` — отсутствует/неверный API-ключ.

### Служебный healthcheck

```
GET /health
```

Без API-ключа (используется Docker healthcheck). Проверяет соединение с PostgreSQL
и RabbitMQ.

---

## Проверка сценариев

### 1. Webhook-приёмник

Запустите простой приёмник на хосте:

```bash
python3 scripts/webhook_receiver.py 9000
```

Consumer в Docker обращается к нему по `host.docker.internal:9000`
(в compose прописан `extra_hosts: host.docker.internal:host-gateway`).

### 2. Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: local-dev-api-key" \
  -H "Idempotency-Key: demo-$(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "150.00",
    "currency": "RUB",
    "description": "Оплата заказа 42",
    "metadata": {"order_id": "42"},
    "webhook_url": "http://host.docker.internal:9000/webhook"
  }'
```

Через 2–5 секунд в логах приёмника появится webhook с `event_type`
`payment.succeeded` или `payment.failed`, а `GET /api/v1/payments/{id}` покажет
финальный статус. Пример проверки:

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: local-dev-api-key"
```

### 3. Идемпотентность

Повторите POST с тем же `Idempotency-Key` и тем же телом — получите тот же
`payment_id` и заголовок `Idempotency-Replayed: true`. С другим телом — `409`.

### 4. Retry и DLQ

Укажите заведомо недоступный webhook:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: local-dev-api-key" \
  -H "Idempotency-Key: dlq-demo-$(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{
    "amount": "5.00",
    "currency": "RUB",
    "description": "DLQ demo",
    "webhook_url": "http://host.docker.internal:1/unreachable"
  }'
```

Что произойдёт:

1. Consumer обработает платёж и обновит статус (статус фиксируется один раз).
2. Webhook будет отправлен 3 раза с паузами 1 и 2 секунды.
3. Сообщение уйдёт в `payments.new.retry.1` (TTL 2s), затем в `payments.new.retry.2`
   (TTL 4s), при каждой доставке webhook снова пробуется 3 раза.
4. После 3-й неудачной попытки обработки сообщение попадёт в `payments.dlq`.

Проверка очередей:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages
```

Ожидаемо: `payments.dlq` содержит сообщение, у него в заголовках
`x-attempts=3` и `x-last-error` с текстом последней ошибки.

Очистить DLQ:

```bash
docker compose exec rabbitmq rabbitmqctl purge_queue payments.dlq
```

### 5. Ошибки API

```bash
# 401
curl -i http://localhost:8000/api/v1/payments/<id>

# 404
curl -i http://localhost:8000/api/v1/payments/00000000-0000-0000-0000-000000000000 \
  -H "X-API-Key: local-dev-api-key"
```

---

## Как устроено

### Модели

`payments`:

- `id` UUID (PK);
- `amount` `NUMERIC(18,2)`, `currency` (`RUB`/`USD`/`EUR`);
- `description`, `metadata` JSONB;
- `status` (`pending`/`succeeded`/`failed`), `processed_at`;
- `idempotency_key` (UNIQUE), `request_hash` (SHA-256 канонического тела запроса);
- `webhook_url`, `created_at`;
- CHECK-констрейнты на сумму, валюту и статус.

`outbox`:

- `id` UUID (PK, он же `event_id` события);
- `event_type`, `payload` JSONB;
- `created_at`, `published_at`, `attempts`, `last_error`;
- partial index по неопубликованным событиям.

Миграции: `alembic upgrade head` (выполняется автоматически в контейнере `api`).

### Outbox pattern

1. В одной транзакции сохраняются платёж и outbox-событие.
2. Фоновая задача в процессе API каждую секунду забирает батч неопубликованных
   событий через `SELECT ... FOR UPDATE SKIP LOCKED`.
3. Публикует persistent-сообщение в RabbitMQ и ждёт publisher confirm
   (aio-pika `publisher_confirms=True` по умолчанию).
4. Только после подтверждения ставит `published_at` и коммитит.
5. При ошибке публикации увеличивает `attempts`, пишет `last_error` и пробует
   снова на следующей итерации.

`SKIP LOCKED` позволяет безопасно запускать несколько API-воркеров.
Событие публикуется **at-least-once**: в редком случае сбоя после confirm,
но до коммита БД, возможна повторная публикация. Consumer к этому готов.

### Consumer и идемпотентность обработки

- Один обработчик на очередь `payments.new`.
- Строка платежа блокируется через `SELECT ... FOR UPDATE` на время эмуляции,
  поэтому параллельные доставки одного события не создают конфликтующих статусов.
- Если платёж уже в терминальном статусе (`succeeded`/`failed`), эмуляция
  пропускается — повторная доставка лишь повторяет webhook.
- Webhook считается доставленным при любом `2xx`.
- Заголовок `X-Webhook-Event-Id` позволяет получателю дедуплицировать повторные
  уведомления.

### Retry и DLQ

- Ошибки обработки (недоступность БД, webhook после своих ретраев, неожиданные
  исключения) переводят сообщение в retry-очередь с TTL.
- Счётчик попыток хранится в заголовке `x-retry-count`.
- 3 попытки всего: первая + две через очереди с TTL 2s и 4s.
- После этого сообщение публикуется в `payments.dlx` → `payments.dlq`.
- Если consumer не смог даже запланировать retry (например, упал брокер),
  `AckPolicy.REJECT_ON_ERROR` + DLX основной очереди отправят сообщение в DLQ.

### Эмуляция шлюза

- Задержка 2–5 секунд (`asyncio.sleep`, настраивается);
- 90% — успех (`succeeded`), 10% — отказ (`failed`);
- отказ шлюза — это **бизнес-результат**, а не техническая ошибка: сообщение
  не ретраится, клиент получает webhook `payment.failed`.

### Аутентификация

Статический ключ `X-API-Key` проверяется через `secrets.compare_digest`
(константное сравнение). Ключ и схема видны в Swagger UI.

---

## Конфигурация

Переменные окружения (см. `.env.example`):

| Переменная                        | По умолчанию                                                    | Описание |
|-----------------------------------|-----------------------------------------------------------------|----------|
| `API_KEY`                         | `local-dev-api-key`                                             | Статический API-ключ |
| `DATABASE_URL`                    | `postgresql+asyncpg://payments:payments@localhost:5432/payments`| DSN PostgreSQL |
| `RABBITMQ_URL`                    | `amqp://guest:guest@localhost:5672/`                            | DSN RabbitMQ |
| `LOG_LEVEL`                       | `INFO`                                                          | Уровень логирования |
| `OUTBOX_POLL_INTERVAL_SECONDS`    | `1.0`                                                           | Период опроса outbox |
| `OUTBOX_BATCH_SIZE`               | `50`                                                            | Размер батча |
| `OUTBOX_PUBLISH_TIMEOUT_SECONDS`  | `10.0`                                                          | Таймаут publisher confirm |
| `WEBHOOK_TIMEOUT_SECONDS`         | `5.0`                                                           | Таймаут HTTP-запроса webhook |
| `WEBHOOK_MAX_ATTEMPTS`            | `3`                                                             | Попыток отправки webhook |
| `WEBHOOK_BACKOFF_SECONDS`         | `1.0`                                                           | Базовая задержка (далее ×2) |
| `PROCESSING_DELAY_MIN_SECONDS`    | `2.0`                                                           | Мин. задержка эмуляции |
| `PROCESSING_DELAY_MAX_SECONDS`    | `5.0`                                                           | Макс. задержка эмуляции |
| `PROCESSING_SUCCESS_RATE`         | `0.9`                                                           | Вероятность успеха |

Для локального запуска без Docker:

```bash
cp .env.example .env
```

---

## Разработка

```bash
# зависимости и виртуальное окружение
uv sync

# тесты
uv run pytest

# линтер и форматтер
uv run ruff check .
uv run ruff format --check .
uv run mypy app

# миграции (нужен запущенный PostgreSQL)
uv run alembic upgrade head
```

Unit-тесты покрывают:

- retry/backoff отправки webhook (включая сетевые ошибки);
- стабильность хэша тела запроса для идемпотентности;
- маппинг попыток на retry-очереди;
- проверку API-ключа.

### Локальный запуск API и consumer

```bash
docker compose up -d postgres rabbitmq
cp .env.example .env
uv run alembic upgrade head

# терминал 1
uv run uvicorn app.main:app --reload

# терминал 2
uv run faststream run app.consumer:app
```

---

## Структура проекта

```
.
├── app/
│   ├── main.py                 # FastAPI app, lifespan, outbox relay
│   ├── consumer.py             # FastStream consumer, retry/DLQ
│   ├── config.py               # pydantic-settings
│   ├── db.py                   # async engine и сессии
│   ├── logging.py
│   ├── api/
│   │   ├── deps.py             # X-API-Key, сессия БД
│   │   └── v1/payments.py      # POST/GET эндпоинты
│   ├── models/                 # Payment, Outbox, enum'ы
│   ├── schemas/                # Pydantic-схемы
│   ├── messaging/
│   │   ├── broker.py
│   │   └── topology.py         # exchange/queues/retry/DLQ
│   └── services/
│       ├── payment_service.py  # создание с идемпотентностью
│       ├── outbox_relay.py     # публикация outbox
│       ├── gateway.py          # эмуляция шлюза
│       └── webhook.py          # отправка webhook с retry
├── alembic/                    # async env + initial migration
├── tests/                      # unit-тесты
├── scripts/webhook_receiver.py # демо-приёмник webhook
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml + uv.lock
└── README.md
```

---

## Принятые допущения и ограничения

- **10% ошибок эмуляции — финальный `failed`**, а не технический сбой.
  Retry/DLQ предназначены для инфраструктурных ошибок.
- **3 попытки обработки всего** (первая + 2 retry, задержки 2s/4s).
  Чтобы добавить третью retry-очередь, расширьте `RETRY_DELAYS_MS` в
  `app/messaging/topology.py`.
- **Outbox relay работает внутри процесса API**, чтобы не добавлять пятый сервис
  в compose. При нескольких воркерах безопасен благодаря `SKIP LOCKED`.
  В высоконагруженной системе его стоит вынести в отдельный worker.
- Доставка webhook — **at-least-once**: при повторной доставке сообщения webhook
  может прийти повторно с тем же `X-Webhook-Event-Id`.
- Webhook не подписывается секретом (не требуется заданием). В проде стоит
  добавить HMAC-подпись и защиту от SSRF для `webhook_url`.
- События outbox не архивируются и не удаляются; для продакшена нужна очистка
  опубликованных записей.
- `Idempotency-Key` уникален глобально (не по клиенту).
