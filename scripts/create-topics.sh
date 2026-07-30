#!/bin/sh
# Создание топиков для практической работы 3.
set -e
BS="${BOOTSTRAP:-kafka1:9092}"

create() {
  topic="$1"
  parts="${2:-3}"
  rf="${3:-2}"
  echo "Creating topic $topic (partitions=$parts rf=$rf)..."
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$parts" \
    --replication-factor "$rf" || true
}

# Задание 1
create messages 3 2
create filtered_messages 3 2
create blocked_users 3 2
create banned_words 1 2

# Задание 2 (ksqlDB)
create user_statistics 3 2

echo "Topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BS" --list
