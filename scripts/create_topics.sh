#!/usr/bin/env sh
# Korak 0: kreira topice orders i order-status (po 3 particije) i orders-dlq (1 particija)
# Pokretanje iz korena projekta: sh scripts/create_topics.sh
for topic in orders order-status; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 \
    --create --if-not-exists --topic "$topic" --partitions 3
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 \
  --create --if-not-exists --topic orders-dlq --partitions 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe
