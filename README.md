# Notification Processor

Сервис **notification-processor** читает события пользовательских действий из **Kafka**, формирует персонализированные уведомления и гарантирует корректную доставку (эмуляция внешнего сервиса) с **идемпотентностью**, **ручным коммитом оффсетов** и обработкой **poison pill**.

Тестовое задание: Инвольта.

## Архитектура

- **Backend**: Go
- **Message broker**: Kafka
- **Database**: PostgreSQL
- **Containerization**: Docker + Docker Compose

### Поток обработки

1. `Kafka → consumer` читает сообщения из топика `user-events` (manual commit).
2. Сообщение парсится в `Event`.
   - Некорректный JSON / невалидный event → сохраняется в `poison_messages`, оффсет коммитится.
3. Для валидного события:
   - Дедупликация по `event_id` (и каналу) в PostgreSQL.
   - Создаются (или подтверждаются) записи уведомлений согласно роутингу.
4. Доставка эмулируется (лог вместо реальной отправки):
   - 10% — временная ошибка (ретраи с экспоненциальной задержкой)
   - 1% — перманентная ошибка (не более 3 попыток)
5. После успешной записи/обновления состояния в БД выполняется **commit оффсета**.

## Правила уведомлений

- `order_created` → `email` + `push`
- `payment_received` → `email`
- `order_shipped` → `push` + `sms`

## Быстрый старт

### Предварительные требования

- Docker + Docker Compose (v2)
- Go (для запуска локально без Docker)

### Запуск через Docker Compose

1) Создайте файл окружения:

```bash
cp .env.example .env
```

2) Запустите сервисы:

```bash
docker compose up --build -d
```

3) Убедитесь, что топик создан:

```bash
docker exec -it broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --describe --topic user-events
```

4) Сгенерируйте тестовые события (продюсером):

```bash
go run ./cmd/demo-producer
```

5) Посмотрите логи обработки:

```bash
docker logs -f notification-processor-service
```

### Запуск без Docker (локально)

1) Поднимите Kafka + Postgres через Compose:

```bash
docker compose up -d broker db init-kafka
```

2) Запустите процессор локально:

```bash
go run ./cmd/notification-processor
```

3) Запустите продюсер:

```bash
go run ./cmd/demo-producer
```

## Переменные окружения

Файл: `.env` (см. `.env.example`).

### PostgreSQL

- `DB_HOST` — хост БД (в Compose: `db`)
- `DB_PORT` — порт (обычно `5432`)
- `DB_NAME` — имя БД
- `DB_USER` — пользователь
- `DB_PASSWORD` — пароль
- `DB_SSLMODE` — режим SSL (например `disable`)
- `DB_MAX_OPEN_CONNS` — (опционально) max открытых коннектов
- `DB_MAX_IDLE_CONNS` — (опционально) max idle коннектов
- `DB_CONN_MAX_LIFETIME` — (опционально) время жизни коннекта (например `5m`)

### Kafka

- `KAFKA_BROKERS` — адрес(а) брокера **внутри Docker-сети** (например `broker:9092` или `broker-1:9092,broker-2:9092`)
- `KAFKA_EXTERNAL_BROKERS` — адрес(а) брокера **с хоста** (например `localhost:29092`) — используется продюсером
- `KAFKA_TOPIC` — топик (по умолчанию `user-events`)
- `KAFKA_GROUP_ID` — consumer group (по умолчанию `notification-processor`)

## Формат Kafka-сообщения

```json
{
  "event_id": "uuid",
  "user_id": 12345,
  "event_type": "order_created|payment_received|order_shipped",
  "timestamp": "RFC3339",
  "payload": { "any": "json" }
}
```

## Структура проекта

```
notification-processor/
├── cmd/
│   ├── demo-producer/            # Генератор тестовых сообщений в Kafka
│   │   └── main.go
│   └── notification-processor/   # Основной сервис (consumer)
│       └── main.go
├── internal/
│   ├── config/                   # Загрузка конфигурации из env
│   │   └── config.go
│   ├── kafka/                    # Kafka consumer (kafka-go), manual commit
│   │   └── consumer.go
│   ├── processor/                # Бизнес-логика: handler, роутинг, ретраи, sender
│   │   ├── handler.go
│   │   ├── retry.go
│   │   ├── routing.go
│   │   ├── sender.go
│   │   └── types.go
│   └── storage/                  # PostgreSQL: подключения и репозиторий
│       ├── postgres.go
│       └── repo.go
├── migrations/                   # SQL миграции (инициализация схемы)
│   └── 0001_init.sql
├── docker-compose.yml            # Инфраструктура (Kafka + Postgres + init-kafka + app)
├── Dockerfile
├── Makefile
├── go.mod
└── README.md
```

## Проверка соответствия требованиям

### 1) Идемпотентность (нет дублей уведомлений)

```bash
docker exec -it notification-processor-postgres psql -U postgres -d notifications -c \
"SELECT event_id, channel, COUNT(*) AS cnt
 FROM notifications
 GROUP BY event_id, channel
 HAVING COUNT(*) > 1
 ORDER BY cnt DESC
 LIMIT 50;"
```

Ожидаемо: `0 rows`.

### 2) Ограничение ретраев (attempts ≤ 3)

```bash
docker exec -it notification-processor-postgres psql -U postgres -d notifications -c \
"SELECT COUNT(*) AS over_limit
 FROM notifications
 WHERE attempts > 3;"
```

Ожидаемо: `0`.

### 3) Manual commit оффсетов (группа и оффсеты видны)

```bash
docker exec -it broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker:9092 \
  --describe \
  --group notification-processor
```

Ожидаемо: по partitions видны `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG`.

### 4) Poison pill

Продюсер генерирует 1 битое сообщение. Оно сохраняется в БД и коммитится, не останавливая обработку.

```bash
docker exec -it notification-processor-postgres psql -U postgres -d notifications -c \
"SELECT topic, partition, message_offset, error
 FROM poison_messages
 ORDER BY created_at DESC
 LIMIT 10;"
```

## Полезные команды

### Запуск unit-тестов

```bash
make test
```

### Посмотреть сообщения в топике

```bash
docker exec -it broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server broker:9092 \
  --topic user-events \
  --from-beginning \
  --timeout-ms 3000 \
  --max-messages 5
```

### Зайти в БД

```bash
docker exec -it notification-processor-postgres psql -U postgres -d notifications
```

### Остановить

```bash
docker compose down
```

## Notes / Troubleshooting

- Если продюсер с хоста не видит топик, используйте `KAFKA_EXTERNAL_BROKERS=localhost:29092` и убедитесь, что топик `user-events` существует.
- Если consumer стартует раньше и не назначает партиции, проверьте логи `init-kafka` и наличие топика через `kafka-topics.sh --describe`.
