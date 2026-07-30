# Kafka Project — практические работы

Локальный Kafka-кластер (3 брокера, KRaft) + приложения на **Go**.

| Работа | Содержание | Запуск |
|--------|------------|--------|
| 1 | Кластер + Kafka UI | `docker compose up -d` |
| 2 | Продюсер + 2 консьюмера | `docker compose --profile hw2 up -d --scale app=2` |
| 3 | Messenger (Goka) + ksqlDB | по умолчанию в compose |

---

## Практическая работа 3 — сервис обмена сообщениями

### Архитектура (задание 1, Goka)

```
blocked_users ──► [blocked-users processor] ──► group table blocked-users-table
                                                      │ Lookup (recipient_id)
messages ──────► [message-filter processor] ──────────┼──► filtered_messages
                                                      │ Lookup (ключ global)
banned_words ──► [banned-words processor] ──► group table banned-words-table
```

**Персистентное хранилище:** Goka **group table** (LevelDB локально + changelog-топик в Kafka).

### Компоненты кода

| Пакет / файл | Назначение |
|--------------|------------|
| `internal/messenger/models.go` | Модели `ChatMessage`, `BlockEvent`, `BlockList`, `WordSet` + JSON codecs |
| `internal/messenger/processors.go` | Колбэки Goka: блокировки, слова, фильтр |
| `internal/messenger/censor.go` | Маскирование запрещённых слов (`***`) |
| `internal/messenger/graph.go` | `DefineGroup` графы процессоров |
| `cmd/messenger/main.go` | Запуск трёх процессоров |
| `testdata/*.jsonl` | Тестовые события |
| `ksqldb-queries.sql` | Задание 2 |

### Топики

| Топик | Назначение | Ключ Kafka |
|-------|------------|------------|
| `messages` | Входящие сообщения | `recipient_id` |
| `filtered_messages` | После блокировок и цензуры | `recipient_id` |
| `blocked_users` | События блокировки | `user_id` |
| `banned_words` | Обновление цензуры | всегда `global` |
| `user_statistics` | Агрегаты ksqlDB | `user_id` |

### Запуск

```bash
docker compose up -d --build
```

Поднимутся: `kafka1/2/3`, `kafka-init`, `kafka-ui`, `messenger`, `ksqldb-server`, `ksqldb-cli`.

Проверка:

```bash
docker compose ps
docker compose logs -f messenger
```

UI: http://localhost:8080  
ksqlDB: http://localhost:8088

### Тестирование задания 1 (блокировки + цензура)

Порядок важен: сначала слова и блокировки, потом сообщения.

#### 1. Запрещённые слова (ключ = `global`)

```bash
docker exec -i kafka1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:9092 \
  --topic banned_words \
  --property parse.key=true \
  --property key.separator=\|
```

Вставьте (каждая строка — `ключ|json`, разделитель `|` чтобы не ломать JSON):

```
global|{"word":"damn","action":"add"}
global|{"word":"idiot","action":"add"}
global|{"word":"spam","action":"add"}
```

`Ctrl+C` для выхода.

#### 2. Блокировки (ключ = `user_id`)

```bash
docker exec -i kafka1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:9092 \
  --topic blocked_users \
  --property parse.key=true \
  --property key.separator=\|
```

```
alice|{"user_id":"alice","blocked_user_id":"bob","action":"block"}
carol|{"user_id":"carol","blocked_user_id":"dave","action":"block"}
```

#### 3. Сообщения (ключ = `recipient_id`)

```bash
docker exec -i kafka1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:9092 \
  --topic messages \
  --property parse.key=true \
  --property key.separator=\|
```

```
alice|{"user_id":"bob","recipient_id":"alice","message":"Hi Alice, damn this is urgent","timestamp":"2026-07-19T18:00:00.000Z"}
alice|{"user_id":"dave","recipient_id":"alice","message":"Hello Alice, damn nice day","timestamp":"2026-07-19T18:00:01.000Z"}
carol|{"user_id":"bob","recipient_id":"carol","message":"Hey carol you idiot","timestamp":"2026-07-19T18:00:02.000Z"}
carol|{"user_id":"dave","recipient_id":"carol","message":"Secret spam offer","timestamp":"2026-07-19T18:00:03.000Z"}
bob|{"user_id":"alice","recipient_id":"bob","message":"Hi Bob, see you later","timestamp":"2026-07-19T18:00:04.000Z"}
```

#### 4. Ожидаемый результат в `filtered_messages`

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 \
  --topic filtered_messages \
  --from-beginning \
  --property print.key=true
```

| Вход | Ожидание |
|------|----------|
| bob → alice | **DROP** (alice блокирует bob) |
| dave → alice | PASS, `damn` → `****` |
| bob → carol | PASS, `idiot` → `*****` |
| dave → carol | **DROP** (carol блокирует dave) |
| alice → bob | PASS без изменений |

В логах `messenger` будут строки `DROP` / `PASS`.

---

## Задание 2 (опционально) — ksqlDB

### Запуск запросов

```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```

В CLI:

```sql
RUN SCRIPT '/queries/ksqldb-queries.sql';
```

Или выполните запросы из [`ksqldb-queries.sql`](ksqldb-queries.sql) по одному.

### Проверочные запросы

```sql
-- Общее количество отправленных сообщений
SELECT * FROM total_messages EMIT CHANGES LIMIT 1;

-- Число уникальных получателей
SELECT * FROM unique_recipients EMIT CHANGES LIMIT 1;

-- Сообщения по пользователям
SELECT * FROM messages_per_user EMIT CHANGES;

-- Статистика по пользователям (топик user_statistics)
SELECT * FROM user_statistics EMIT CHANGES;
```

После отправки тестовых сообщений из задания 1 таблицы обновятся в реальном времени.

---

## Практическая работа 2 (кратко)

```bash
docker compose --profile hw2 up -d --build --scale app=2
docker compose logs -f app
```

Топик для HW2: см. [`topic.txt`](topic.txt) (исторически `messages` с 3 партициями / RF=2).

---

## Остановка

```bash
docker compose down
# с данными Goka (если процессор ругается на local cache):
docker compose down -v
```

> Если после `docker compose down` (без `-v`) messenger пишет
> `kafka tells us there's no message... delete your local cache` —
> удалите том: `docker volume rm kafkaproject_messenger_data` и поднимите снова.
