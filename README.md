# Асинхронный сервис процессинга платежей

Сервис принимает запросы на оплату, обрабатывает их через эмуляцию платёжного шлюза и сообщает клиенту результат через webhook.

Стек: FastAPI + Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic, Docker Compose.

## Запуск

```bash
docker compose up -d --build
```

Поднимутся сервисы:

| Сервис | Что делает |
|---|---|
| `postgres` | база данных |
| `rabbitmq` | брокер, UI: http://localhost:15672 (guest / guest) |
| `migrate` | применяет миграции Alembic и завершается |
| `api` | HTTP API, http://localhost:8000, Swagger: http://localhost:8000/docs |
| `outbox-relay` | публикует события из таблицы `outbox` в RabbitMQ |
| `consumer` | обрабатывает платёж, обновляет статус, отправляет webhook |
| `webhook-receiver` | демо-получатель webhook'ов, по умолчанию отвечает 503 на 30% запросов, чтобы были видны повторные попытки |

API-ключ по умолчанию `dev-api-key`, задаётся переменной `API_KEY`. Остальные настройки описаны в `app/config.py` и задаются переменными окружения.

## API

Все запросы требуют заголовок `X-API-Key`.

### Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: dev-api-key" \
  -H "Idempotency-Key: order-1001" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Заказ 1001",
        "metadata": {"order_id": 1001},
        "webhook_url": "http://webhook-receiver:9000/webhook"
      }'
```

```http
HTTP/1.1 202 Accepted

{"payment_id": "54cac036-dfac-4224-a8df-d4aced6c8cab", "status": "pending", "created_at": "2026-12-02T16:11:39.868791Z"}
```

- Повтор с тем же `Idempotency-Key` и тем же телом возвращает тот же платёж, новый не создаётся.
- Тот же `Idempotency-Key` с другим телом даёт `409 Conflict`.
- Без `X-API-Key` или с неверным ключом: `401`. Без `Idempotency-Key`, с валютой не из RUB/USD/EUR или неположительной суммой: `422`.

### Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/54cac036-dfac-4224-a8df-d4aced6c8cab -H "X-API-Key: dev-api-key"
```

```json
{
  "payment_id": "54cac036-dfac-4224-a8df-d4aced6c8cab",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Заказ 1001",
  "metadata": {"order_id": 1001},
  "status": "succeeded",
  "idempotency_key": "order-1001",
  "webhook_url": "http://webhook-receiver:9000/webhook",
  "created_at": "2026-12-02T16:11:39.868791Z",
  "processed_at": "2026-12-02T16:11:43.174806Z",
  "webhook_sent_at": "2026-12-02T16:11:43.201110Z"
}
```

### Webhook

Consumer отправляет `POST` на `webhook_url`:

```json
{"payment_id": "...", "status": "succeeded", "amount": "1500.00", "currency": "RUB", "processed_at": "..."}
```

Ответ не из 2xx или сетевая ошибка считаются неудачей и запускают повторную попытку. Доставка at-least-once: получатель должен быть идемпотентным по `payment_id`.

Что получил демо-получатель: `curl http://localhost:9000/received`. Чтобы увидеть DLQ, создайте платёж с `"webhook_url": "http://webhook-receiver:9000/always-fail"`.

## Как устроено

```
POST /payments ──► одна транзакция: INSERT payments + INSERT outbox
                                         │
                          outbox-relay (SELECT … FOR UPDATE SKIP LOCKED)
                                         │ publish с publisher confirm, затем published_at = now()
                                         ▼
        exchange "payments" ──payments.new──► queue "payments.new" ──► consumer
                ▲                                     │ x-dead-letter-exchange
                │ TTL истёк                            ▼
        queue "payments.retry"               exchange "payments.dlx" ──► queue "payments.dlq"
        (TTL = 1 с, 2 с, …)
```

### Outbox

Платёж и событие `payments.new` пишутся в одной транзакции, поэтому событие не теряется, если брокер недоступен или API упал сразу после коммита. Релей читает неопубликованные строки пачками с `FOR UPDATE SKIP LOCKED` (можно запускать несколько реплик), публикует их с подтверждением от RabbitMQ и только после этого ставит `published_at`. Если процесс упадёт между публикацией и коммитом, событие уйдёт повторно, поэтому consumer идемпотентен.

### Идемпотентность

- API: уникальный индекс на `idempotency_key` и `INSERT … ON CONFLICT DO NOTHING`. Из двух одновременных запросов с одним ключом вставка проходит только у одного, второй читает уже созданную строку. Хэш тела (`request_hash`) отличает честный повтор от повторного использования ключа с другими данными.
- Consumer: шлюз вызывается только для платежа в статусе `pending`, а статус меняется условным `UPDATE … WHERE status = 'pending'`, поэтому повторная доставка сообщения не проведёт платёж второй раз. Отметка `webhook_sent_at` не даёт повторно слать webhook после успешной доставки.

### Retry и DLQ

Consumer подтверждает сообщения вручную. При ошибке (webhook недоступен, сбой БД) сообщение публикуется в `payments.retry` с заголовком `x-attempt` и TTL `RETRY_BASE_DELAY * 2^(attempt-1)`, после чего исходное подтверждается. Когда TTL истекает, RabbitMQ возвращает сообщение в `payments.new`. Задержка не держит consumer и переживает его перезапуск. После `MAX_ATTEMPTS` (3) неудачных попыток сообщение отклоняется (`reject`, `requeue=False`) и через `payments.dlx` попадает в `payments.dlq`.

Отказ шлюза (10%) не считается ошибкой: это бизнес-результат, платёж получает статус `failed`, и клиенту уходит webhook.

## Структура

```
app/
  api.py           эндпоинты, проверка API-ключа, идемпотентность
  broker.py        топология RabbitMQ: exchange'и, очереди, DLX
  config.py        настройки из переменных окружения
  consumer.py      обработчик: эмуляция шлюза, статус, webhook, retry, DLQ
  db.py            async engine и сессии
  models.py        таблицы payments и outbox
  outbox_relay.py  публикация outbox в RabbitMQ
  schemas.py       Pydantic-схемы запросов, ответов и сообщений
alembic/           миграции
webhook_receiver/  демо-получатель webhook'ов
```
