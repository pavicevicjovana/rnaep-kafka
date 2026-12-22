# Korak 0: kreira topice orders i order-status (po 3 particije) i orders-dlq (1 particija)
# Pokretanje iz korena projekta: .\scripts\create_topics.ps1
foreach ($topic in @("orders", "order-status")) {
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 `
        --create --if-not-exists --topic $topic --partitions 3
}
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 `
    --create --if-not-exists --topic orders-dlq --partitions 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server :9092 --describe
