# Практическая работа 2: продюсер и два консьюмера

Приложение на **Go**: 1 продюсер + `SingleMessageConsumer` + `BatchMessageConsumer`.
Работает с кластером из практической работы 1 (3 брокера, KRaft).

## Архитектура

```
┌──────────────── app (replicas: 2) ────────────────┐
│  Producer ──push──► topic «messages» (3 part, RF=2)│
│                         │                          │
│         ┌───────────────┼───────────────┐          │
│         ▼               ▼               ▼          │
│  SingleMessageConsumer   BatchMessageConsumer      │
│  group: single-message-group                       │
│  group: batch-message-group                        │
│  (разные group_id → оба читают одни и те же msg)   │
└────────────────────────────────────────────────────┘
```

## Классы / пакеты

| Пакет / тип | Назначение |
|-------------|------------|
| `internal/message.Event` | Модель сообщения (`id`, `payload`, `created_at`) |
| `internal/message.Serialize` / `Deserialize` | JSON-сериализация; ошибки пишутся в консоль |
| `internal/producer.Producer` | Push в Kafka, **At Least Once** (`acks=all`, `retries=5`) |
| `internal/consumer.SingleMessageConsumer` | Чтение **по одному**, **авто-коммит** оффсета |
| `internal/consumer.BatchMessageConsumer` | Пачка **≥ 10** сообщений, **ручной** `CommitMessages` |
| `cmd/app/main.go` | Запуск продюсера и обоих консьюмеров параллельно |

### Ключевые параметры

**Producer**
- `RequiredAcks = RequireAll` (`acks=all`) — ждём подтверждения от ISR → At Least Once
- `MaxAttempts = 5` — повторы при сбоях (`retries`)

**SingleMessageConsumer**
- `GroupID = single-message-group`
- `CommitInterval > 0` — автоматический commit
- `MinBytes=1`, небольшой `MaxBytes` — предпочтение маленьких poll

**BatchMessageConsumer**
- `GroupID = batch-message-group` (другой group_id → те же сообщения независимо)
- `CommitInterval = 0` — только ручной commit после пачки
- `MinBytes` / `MaxWait` — аналоги `fetch.min.bytes` и `fetch.max.wait.ms`
- После обработки пачки: `reader.CommitMessages(...)` (аналог `consumer.Commit()`)

## Топик

См. файл [`topic.txt`](topic.txt).

Создание:

```bash
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh \
  --create --topic messages \
  --partitions 3 --replication-factor 2 \
  --bootstrap-server kafka1:9092
```

Описание:

```bash
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh \
  --describe --topic messages \
  --bootstrap-server kafka1:9092
```

## Запуск

### 1. Кластер + приложение (2 экземпляра)

```bash
docker compose up -d --build --scale app=2
```

В `docker-compose.yml` указано `deploy.replicas: 2`. Для обычного Compose (без Swarm)
масштабирование задаётся флагом `--scale app=2`.

### 2. Логи

```bash
docker compose logs -f app
```

Ожидается:
- строки `[producer] отправка: ...`
- строки `[SingleMessageConsumer[...]] получено ...`
- строки `[BatchMessageConsumer[...]] получено ...` и `commit пачки из 10 сообщений`
- два контейнера `app` (разные hostname / INSTANCE)

### 3. Kafka UI

Откройте http://localhost:8080 → кластер `local-cluster` → топик `messages`
(3 партиции, replication factor 2, сообщения и consumer groups).

### 4. Остановка

```bash
docker compose stop app
# или всё:
docker compose down
```

## Локальный запуск без Docker-образа приложения

Кластер должен быть запущен (`docker compose up -d kafka1 kafka2 kafka3`).

С хоста advertised listeners указывают на имена `kafka1/2/3`, поэтому удобнее
запускать приложение в Docker. Альтернатива — добавить в `hosts`:

```
127.0.0.1 kafka1 kafka2 kafka3
```

и пробросить порты (уже есть: 9092, 9095, 9096), затем:

```bash
go run ./cmd/app
```

с `KAFKA_BROKERS=localhost:9092` — **не сработает** без доп. listener'ов,
потому что брокер вернёт `kafka1:9092`. Рекомендуемый путь — Docker.

## Как проверить соответствие заданию

1. **Топик:** `topic.txt` + `--describe` → 3 партиции, RF=2  
2. **Продюсер:** в логах есть отправка; в UI растёт offset  
3. **At Least Once:** в коде `RequiredAcks: RequireAll`, `MaxAttempts: 5`  
4. **Single consumer:** сообщения по одному, group `single-message-group`, auto-commit  
5. **Batch consumer:** пачки по 10, один commit на пачку, group `batch-message-group`  
6. **Одинаковые сообщения у обоих типов:** разные `group_id`  
7. **Два экземпляра:** `docker compose ps` показывает 2 контейнера `app`  
8. **Ошибки:** сериализация/poll/commit логируются, цикл не останавливается  

## Чек-лист

- [x] Топик с 3 партициями и 2 репликами  
- [x] 1 продюсер + 2 консьюмера  
- [x] JSON сериализация / десериализация  
- [x] At Least Once (`acks=all` + retries)  
- [x] Auto-commit (single) и manual commit (batch)  
- [x] Разные `group_id`  
- [x] `replicas` / `--scale app=2`  
- [x] `README.md` + `topic.txt` + `docker-compose.yml`  
