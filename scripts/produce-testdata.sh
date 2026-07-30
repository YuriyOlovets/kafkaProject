#!/bin/sh
# Отправка тестовых данных в топики (запускать внутри сети Docker / через docker exec).
# Использование на хосте:
#   docker compose run --rm -v "$(pwd)/testdata:/testdata" kafka1 /bin/bash -c "$(cat scripts/produce-testdata.sh)"
# Проще — см. команды в README.md
set -e
BS="${BOOTSTRAP:-kafka1:9092}"

echo "=== banned_words (key=global) ==="
while IFS= read -r line; do
  [ -z "$line" ] && continue
  echo "$line" | /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BS" \
    --topic banned_words \
    --property "parse.key=true" \
    --property "key.separator=|" <<EOF
global|$line
EOF
done < /testdata/banned_words.jsonl

echo "=== blocked_users (key=user_id) ==="
# Ручная отправка предпочтительнее — см. README
