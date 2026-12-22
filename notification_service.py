# notification_service.py - CONSUMER: obavestava kupca o porudzbini
from confluent_kafka import Consumer

from config import KAFKA_BOOTSTRAP, TOPIC_ORDERS, TOPIC_STATUS
from events import parse_event

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "notifications",
    "auto.offset.reset": "earliest",
})
consumer.subscribe([TOPIC_ORDERS, TOPIC_STATUS])

print("Notification servis ceka poruke... (Ctrl+C za kraj)")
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
        except ValueError:
            continue  # neispravne poruke obradjuje DLQ

        status = {"ORDER_CREATED": "primljena", "ORDER_CONFIRMED": "potvrdjena",
                  "ORDER_CANCELLED": "otkazana"}[event["event_type"]]
        print("SMS za", event["payload"]["customer"], "- porudzbina",
              event["order_id"], "je", status)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
