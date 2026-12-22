# order_service.py - PRODUCER: prima porudzbine preko REST API-ja i objavljuje ih u Kafku
import json
import uuid

from confluent_kafka import Producer
from fastapi import FastAPI
from pydantic import BaseModel

from config import KAFKA_BOOTSTRAP, TOPIC_ORDERS
from events import create_event

app = FastAPI(title="Velura - order service")
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


class Item(BaseModel):
    product: str
    color: str
    size: str
    quantity: int
    price: float


class Order(BaseModel):
    customer: str
    items: list[Item]


def delivery_report(err, msg):
    if err is not None:
        print("Greska pri slanju:", err)
    else:
        print("Poslato:", msg.key().decode(), "-> particija", msg.partition(),
              "offset", msg.offset())


@app.post("/orders")
def create_order(order: Order):
    order_id = "ORD-" + uuid.uuid4().hex[:8]
    payload = order.model_dump()
    payload["total"] = sum(item["quantity"] * item["price"] for item in payload["items"])
    event = create_event("ORDER_CREATED", order_id, payload)

    # kljuc = porudzbina: svi dogadjaji jedne porudzbine idu u istu particiju
    producer.produce(TOPIC_ORDERS, key=order_id, value=json.dumps(event),
                     callback=delivery_report)
    producer.poll(0)

    return {"status": "primljeno", "order_id": order_id}
