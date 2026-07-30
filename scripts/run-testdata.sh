#!/bin/bash
set -e
BS=kafka1:9092

echo "=== banned_words ==="
printf '%s\n' \
  'global|{"word":"damn","action":"add"}' \
  'global|{"word":"idiot","action":"add"}' \
  'global|{"word":"spam","action":"add"}' \
| /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BS" --topic banned_words \
  --property parse.key=true --property key.separator='|'

sleep 2
echo "=== blocked_users ==="
printf '%s\n' \
  'alice|{"user_id":"alice","blocked_user_id":"bob","action":"block"}' \
  'carol|{"user_id":"carol","blocked_user_id":"dave","action":"block"}' \
| /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BS" --topic blocked_users \
  --property parse.key=true --property key.separator='|'

sleep 5
echo "=== messages (unique timestamps to avoid confusion) ==="
TS=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
printf '%s\n' \
  "alice|{\"user_id\":\"bob\",\"recipient_id\":\"alice\",\"message\":\"Hi Alice, damn this is urgent\",\"timestamp\":\"$TS\"}" \
  "alice|{\"user_id\":\"dave\",\"recipient_id\":\"alice\",\"message\":\"Hello Alice, damn nice day\",\"timestamp\":\"$TS\"}" \
  "carol|{\"user_id\":\"bob\",\"recipient_id\":\"carol\",\"message\":\"Hey carol you idiot\",\"timestamp\":\"$TS\"}" \
  "carol|{\"user_id\":\"dave\",\"recipient_id\":\"carol\",\"message\":\"Secret spam offer\",\"timestamp\":\"$TS\"}" \
  "bob|{\"user_id\":\"alice\",\"recipient_id\":\"bob\",\"message\":\"Hi Bob, see you later\",\"timestamp\":\"$TS\"}" \
| /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BS" --topic messages \
  --property parse.key=true --property key.separator='|'

echo "DONE"
