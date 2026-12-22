# generate_orders.py - simulira kupce: ispravne, neispravne i duplirane poruke
# Pokretanje: python generate_orders.py 30
import json
import random
import sys
import uuid

import httpx
from confluent_kafka import Producer

from config import KAFKA_BOOTSTRAP, ORDER_SERVICE_URL, TOPIC_ORDERS
from events import create_event

PRODUCTS = {"Letnja haljina": 2500, "Farmerke plave": 3500, "Zimska jakna": 8000,
            "Bela majica": 800, "Duks sa kapuljacom": 2200, "Vuneni dzemper": 3200}
CUSTOMERS = ["Ana", "Marko", "Jelena", "Nikola", "Milica", "Stefan"]
COLORS = ["Crna", "Bela", "Plava", "Siva"]
SIZES = ["S", "M", "L", "XL"]


def random_items():
    return [{"product": name, "color": random.choice(COLORS), "size": random.choice(SIZES),
             "quantity": random.randint(1, 4), "price": PRODUCTS[name]}
            for name in random.sample(list(PRODUCTS), 2)]


def random_event():
    items = random_items()
    total = sum(i["quantity"] * i["price"] for i in items)
    payload = {"customer": random.choice(CUSTOMERS), "items": items, "total": total}
    return create_event("ORDER_CREATED", "ORD-" + uuid.uuid4().hex[:8], payload)


def invalid_message():
    event = random_event()
    kind = random.choice(["json", "polje", "kolicina", "tip"])
    if kind == "json":
        return event["order_id"], json.dumps(event)[:40]  # odsecen JSON
    if kind == "polje":
        del event["event_id"]                             # nedostaje obavezno polje
    if kind == "kolicina":
        event["payload"]["items"][0]["quantity"] = -5     # negativna kolicina
    if kind == "tip":
        event["event_type"] = "NEPOZNAT"                  # nepoznat tip dogadjaja
    return event["order_id"], json.dumps(event)


def delivery_report(err, msg):
    if err is not None:
        print("Greska pri slanju:", err)
    else:
        print("   upisano: particija", msg.partition(), "offset", msg.offset())


# neispravne i duplirane poruke saljemo direktno u Kafku (kao pokvaren servis),
# jer bi ih order_service odbio
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
count = int(sys.argv[1]) if len(sys.argv) > 1 else 30

for i in range(1, count + 1):
    if i % 6 == 0:
        key, value = invalid_message()
        print(i, "NEISPRAVNA poruka", key)
        producer.produce(TOPIC_ORDERS, key=key, value=value, callback=delivery_report)
    elif i % 10 == 0:
        event = random_event()
        print(i, "DUPLIRANA poruka", event["order_id"], "(isti event_id dva puta)")
        for _ in range(2):
            producer.produce(TOPIC_ORDERS, key=event["order_id"], value=json.dumps(event),
                             callback=delivery_report)
    else:
        order = {"customer": random.choice(CUSTOMERS), "items": random_items()}
        response = httpx.post(ORDER_SERVICE_URL + "/orders", json=order)
        print(i, response.json())
    producer.flush()
