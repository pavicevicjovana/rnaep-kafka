# inventory_service.py - PRODUCER-CONSUMER: cita porudzbine, proverava zalihe
# i objavljuje ORDER_CONFIRMED ili ORDER_CANCELLED
import json
import uuid

from confluent_kafka import Consumer, Producer

from config import KAFKA_BOOTSTRAP, TOPIC_ORDERS, TOPIC_STATUS
from dlq import send_to_dlq
from events import create_event, parse_event

# najvise komada jednog artikla koje mozemo da isporucimo po porudzbini
# (pojednostavljena provera zaliha)
AVAILABLE = {"Letnja haljina": 3, "Farmerke plave": 4, "Zimska jakna": 2,
             "Bela majica": 4, "Duks sa kapuljacom": 4, "Vuneni dzemper": 3}

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "inventory",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,  # offset potvrdjujemo sami, tek posle obrade
})
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def on_assign(consumer, partitions):
    print("Dodeljene particije:", [p.partition for p in partitions])


def check_stock(event):
    order_id = event["order_id"]
    payload = event["payload"]
    result = {"customer": payload["customer"], "total": payload["total"]}
    event_type = "ORDER_CONFIRMED"

    for item in payload["items"]:
        if item["quantity"] > AVAILABLE.get(item["product"], 0):
            event_type = "ORDER_CANCELLED"
            result["reason"] = "Nema dovoljno na zalihama: " + item["product"]
            break

    # isti ulazni dogadjaj uvek daje isti event_id (bitno ako poruka stigne dva puta)
    event_id = str(uuid.uuid5(uuid.UUID(event["event_id"]), event_type))
    return create_event(event_type, order_id, result, event_id)


consumer.subscribe([TOPIC_ORDERS], on_assign=on_assign)

print("Inventory servis radi... (Ctrl+C za kraj)")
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
            if event["event_type"] == "ORDER_CREATED":
                status = check_stock(event)
                producer.produce(TOPIC_STATUS, key=status["order_id"], value=json.dumps(status))
                producer.flush()
                print("Particija", msg.partition(), "-", status["order_id"], status["event_type"])
        except Exception as e:  # losa poruka ne sme da zaustavi servis
            send_to_dlq(producer, msg, e)

        consumer.commit(message=msg, asynchronous=False)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    producer.flush()
