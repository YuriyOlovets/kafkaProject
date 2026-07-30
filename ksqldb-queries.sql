-- Практическая работа 3, задание 2: ksqlDB-запросы
--
-- Запуск CLI:
--   docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
--
-- Затем выполните запросы ниже (по одному) или:
--   RUN SCRIPT '/queries/ksqldb-queries.sql';

SET 'auto.offset.reset' = 'earliest';

-- ---------------------------------------------------------------------------
-- 1) Исходный поток входящих сообщений из топика messages
-- ---------------------------------------------------------------------------
CREATE STREAM IF NOT EXISTS messages_stream (
    user_id       VARCHAR,
    recipient_id  VARCHAR,
    message       VARCHAR,
    timestamp     VARCHAR
) WITH (
    KAFKA_TOPIC = 'messages',
    VALUE_FORMAT = 'JSON'
);

-- ---------------------------------------------------------------------------
-- 2) Таблица: общее количество отправленных сообщений
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS total_messages AS
    SELECT
        'all' AS scope,
        COUNT(*) AS total_sent
    FROM messages_stream
    GROUP BY 'all'
    EMIT CHANGES;

-- ---------------------------------------------------------------------------
-- 3) Таблица: число уникальных получателей (по всем сообщениям)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS unique_recipients AS
    SELECT
        'all' AS scope,
        COUNT_DISTINCT(recipient_id) AS unique_recipient_count
    FROM messages_stream
    GROUP BY 'all'
    EMIT CHANGES;

-- ---------------------------------------------------------------------------
-- 4) Таблица: количество сообщений, отправленных каждым пользователем
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS messages_per_user AS
    SELECT
        user_id,
        COUNT(*) AS messages_sent
    FROM messages_stream
    GROUP BY user_id
    EMIT CHANGES;

-- ---------------------------------------------------------------------------
-- 5) Таблица user_statistics: агрегация по пользователю → топик user_statistics
--    - messages_sent
--    - unique_recipients
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS user_statistics
    WITH (KAFKA_TOPIC = 'user_statistics', VALUE_FORMAT = 'JSON') AS
    SELECT
        user_id,
        COUNT(*) AS messages_sent,
        COUNT_DISTINCT(recipient_id) AS unique_recipients
    FROM messages_stream
    GROUP BY user_id
    EMIT CHANGES;
