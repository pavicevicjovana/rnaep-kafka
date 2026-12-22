# database_service.py - CONSUMER: upisuje dogadjaje u bazu
from confluent_kafka import Consumer, Producer

from config import KAFKA_BOOTSTRAP, TOPIC_ORDERS, TOPIC_STATUS
from database import connect, save_event
from dlq import send_to_dlq
from events import parse_event

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "database",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})  # samo za DLQ
db = connect()


def on_assign(consumer, partitions):
    print("Dodeljene particije:", [f"{p.topic}[{p.partition}]" for p in partitions])


consumer.subscribe([TOPIC_ORDERS, TOPIC_STATUS], on_assign=on_assign)

print("Database servis radi... (Ctrl+C za kraj)")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Greska:", msg.error())
            continue

        try:
            event = parse_event(msg.value())
            saved = save_event(db, event, msg.value().decode("utf-8"))
            print("UPISANO" if saved else "DUPLIKAT (preskocen)",
                  event["event_type"], event["order_id"])
        except Exception as e:
            # neispravne poruke iz topica orders vec salje inventory servis,
            # pa ih ovde samo preskacemo da u DLQ ne bi bile dva puta
            if msg.topic() == TOPIC_ORDERS and isinstance(e, ValueError):
                print("Preskocena neispravna poruka, offset", msg.offset())
            else:
                send_to_dlq(producer, msg, e)

        consumer.commit(message=msg, asynchronous=False)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    db.close()
