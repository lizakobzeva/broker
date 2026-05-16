# Архитектура Message Broker

## 1. Обзор

Система состоит из четырёх логических слоёв:

1. **Transport** — REST API (FastAPI)
2. **Broker Engine** — маршрутизация, long-poll, блокировки
3. **Storage** — SQLite, персистентность сообщений и подписок
4. **Client SDK** — обёртка над REST для микросервисов

## 2. Модель данных

### Топик (Topic)

- Канал типа **fan-out**: каждое сообщение доставляется **каждому** подписчику.
- Подписчик хранит собственный offset через таблицу `deliveries` (какие сообщения уже ack).

### Очередь (Queue)

- Канал типа **competing consumers**: сообщение получает **ровно один** worker.
- Параметры при создании:
  - `order`: `fifo` | `lifo`
  - `delivery_mode`: `at_least_once` | `exactly_once`

### Сообщение (Message)

```json
{
  "id": "uuid",
  "channel": "events",
  "channel_type": "topic|queue",
  "body": { "any": "json" },
  "headers": { "source": "publisher" },
  "status": "pending|delivered|acked",
  "created_at": "2026-05-16T12:00:00+00:00",
  "sequence_num": 1
}
```

### Подписка (Subscription)

Уникальна по `(subscriber_id, channel, channel_type)`.

### Доставка (Delivery)

Связь `(message_id, subscriber_id)` со статусом `pending → delivered → acked`.

## 3. Схема БД (SQLite)

```
topics(name PK, created_at)
queues(name PK, queue_order, delivery_mode, created_at)
subscriptions(id, subscriber_id, channel, channel_type, UNIQUE(...))
messages(id PK, channel, channel_type, body, headers, status, created_at, sequence_num)
deliveries(id, message_id FK, subscriber_id, status, delivered_at, acked_at)
```

Файл БД: `BROKER_DB_PATH` (по умолчанию `./data/broker.db`).

## 4. Потоки данных

### Публикация в топик

```mermaid
sequenceDiagram
    participant P as Publisher
    participant API as REST API
    participant E as BrokerEngine
    participant DB as SQLite

    P->>API: POST /topics/events/publish
    API->>E: publish_topic()
    E->>DB: INSERT message
    E->>E: notify all waiters
    API-->>P: message_id
```

### Потребление из очереди (FIFO)

```mermaid
sequenceDiagram
    participant W as Worker
    participant API as REST API
    participant E as BrokerEngine
    participant DB as SQLite

    W->>API: GET /consume?channel=tasks
    API->>E: consume() long-poll
    E->>DB: SELECT oldest pending (no other delivery)
    E->>DB: INSERT delivery (worker, delivered)
    API-->>W: Message
    W->>API: POST /ack
    E->>DB: UPDATE delivery acked
```

## 5. Гарантии доставки

### At-least-once (по умолчанию)

1. Сообщение сохраняется в БД до ack.
2. При `nack` запись `delivery` удаляется — сообщение снова доступно.
3. После перезапуска брокера неподтверждённые сообщения остаются в БД.

### Exactly-once

- Для очередей: повторная выдача блокируется, если delivery уже существует для данного subscriber.
- Сообщение помечается `acked` только когда все deliveries подтверждены (для топика — каждый подписчик отдельно).

## 6. Long polling

`BrokerEngine.consume()` использует `threading.Condition` на ключ `(channel, channel_type, subscriber_id)`:

- При `publish` вызывается `notify_all` для ожидающих consumers.
- Таймаут по умолчанию 30 с → HTTP 204 No Content.

## 7. Выбор технологий

| Решение | Обоснование |
|---------|-------------|
| Python + FastAPI | Быстрая разработка, автодокументация OpenAPI |
| SQLite + WAL | Надёжная персистентность без отдельного сервиса БД |
| REST | Простой протокол, легко тестировать и писать SDK |
| Long poll | Эмуляция push без WebSocket на MVP-этапе |

## 8. План модулей (этапы из задания)

| Этап | Модули |
|------|--------|
| 1. Проектирование | `docs/ARCHITECTURE.md`, `README.md` |
| 2. MVP | `core.py`, `storage.py`, `api.py` |
| 3. SDK + персистентность | `sdk/broker_client/`, SQLite WAL |
| 4. Демо + Docker | `examples/`, `docker-compose.yml` |

## 9. API для SDK

SDK (`BrokerClient`) инкапсулирует:

- `create_topic` / `create_queue`
- `subscribe` / `publish_*` / `consume` / `ack` / `nack`
- `listen()` — итератор с auto-ack
- Повторные попытки при `ConnectError` и 5xx

## 10. Ограничения MVP

- Один узел (без кластеризации)
- Нет TTL, DLQ, Prometheus (возможны как расширения)
- Long poll через HTTP (не AMQP/MQTT)
