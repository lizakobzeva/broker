# Message Broker — брокер сообщений

Собственная реализация брокера сообщений с паттерном **Publisher/Subscriber**, очередями **FIFO/LIFO**, персистентностью на диске и Python SDK.

## Возможности

| Функция | Описание |
|---------|----------|
| **Topics (pub/sub)** | Сообщение доставляется **всем** подписчикам топика |
| **Queues** | Сообщение получает **один** из конкурирующих потребителей |
| **FIFO / LIFO** | Порядок выдачи задаётся при создании очереди |
| **Персистентность** | SQLite (WAL), восстановление после перезапуска |
| **Гарантия доставки** | `at_least_once` (по умолчанию) и `exactly_once` |
| **Long polling** | `/consume` блокируется до появления сообщения |
| **REST API** | Управление топиками, очередями, публикация, подписка |
| **Python SDK** | Клиент с повторными попытками и `listen()` |

## Быстрый старт

### Docker Compose (демо)

```bash
docker compose up --build
```

Поднимаются:
- **broker** — API на `http://localhost:8080`
- **publisher** — публикует в топик `events` и очередь `tasks`
- **subscriber-topic** / **subscriber-topic-2** — оба получают каждое событие топика
- **subscriber-queue** — обрабатывает задачи из очереди

Документация API: `http://localhost:8080/docs`

### Локальный запуск

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install ./sdk

export BROKER_DB_PATH=./data/broker.db
python -m broker.main
```

## Архитектура

```
┌─────────────┐     REST      ┌──────────────────────────────────┐
│  Publisher  │──────────────▶│           API (FastAPI)          │
│  Subscriber │◀──────────────│  topics · queues · publish · ack │
└─────────────┘               └──────────────┬───────────────────┘
                                             │
                                    ┌────────▼────────┐
                                    │  BrokerEngine   │
                                    │  (pub/sub, lock)│
                                    └────────┬────────┘
                                             │
                                    ┌────────▼────────┐
                                    │ Storage (SQLite)│
                                    │  messages, subs │
                                    └─────────────────┘
```

Подробнее: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## REST API (кратко)

| Метод | Путь | Описание |
|-------|------|----------|
| `POST` | `/topics` | Создать топик |
| `POST` | `/queues` | Создать очередь (`order`: fifo/lifo) |
| `POST` | `/topics/{name}/publish` | Опубликовать в топик |
| `POST` | `/queues/{name}/publish` | Опубликовать в очередь |
| `POST` | `/subscribe` | Подписаться |
| `GET` | `/consume` | Получить сообщение (long poll) |
| `POST` | `/ack` | Подтвердить обработку |
| `POST` | `/nack` | Вернуть в очередь (redelivery) |

## Python SDK

```python
from broker_client import BrokerClient

with BrokerClient("http://localhost:8080") as client:
    client.create_topic("events")
    client.subscribe("worker-1", "events", "topic")
    client.publish_topic("events", {"hello": "world"})

    for msg in client.listen("worker-1", "events", "topic"):
        print(msg.body)
```

## Структура проекта

```
broker/           # Сервер брокера
  api.py          # REST endpoints
  core.py         # Логика pub/sub и очередей
  storage.py      # SQLite персистентность
  models.py       # Pydantic-модели
sdk/              # Python клиентская библиотека
examples/         # Демо-микросервисы
docs/             # Архитектурная документация
```

## Соответствие заданию

- ✅ Publisher/Subscriber, топики и очереди
- ✅ FIFO и LIFO
- ✅ Несколько подписчиков на один топик
- ✅ Персистентность и восстановление после рестарта
- ✅ At-least-once и exactly-once
- ✅ Клиентская библиотека (Python)
- ✅ Документация и архитектурная схема
- ✅ Docker + docker-compose + тестовые микросервисы

## Технологии

- **Python 3.12**, FastAPI, Uvicorn
- **SQLite** (файловое хранение, WAL)
- **REST** — протокол взаимодействия
- **httpx** — HTTP-клиент в SDK
