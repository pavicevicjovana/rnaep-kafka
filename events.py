# events.py - struktura (sema) dogadjaja, pravljenje i provera dogadjaja
#
# {
#   "event_id":   jedinstveni identifikator dogadjaja (UUID),
#   "event_type": ORDER_CREATED | ORDER_CONFIRMED | ORDER_CANCELLED,
#   "timestamp":  vreme nastanka (ISO 8601),
#   "order_id":   poslovni identifikator porudzbine,
#   "payload":    dodatni podaci (zavise od tipa)
# }
import json
import uuid
from datetime import datetime, timezone

# obavezna polja u payload-u za svaki tip dogadjaja
PAYLOAD_FIELDS = {
    "ORDER_CREATED": ["customer", "items", "total"],
    "ORDER_CONFIRMED": ["customer", "total"],
    "ORDER_CANCELLED": ["customer", "total", "reason"],
}
ITEM_FIELDS = ["product", "color", "size", "quantity", "price"]


def create_event(event_type, order_id, payload, event_id=None):
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "order_id": order_id,
        "payload": payload,
    }

 
def require(condition, error):
    if not condition:
        raise ValueError(error)


def positive_number(value):
    return type(value) in (int, float) and value > 0


def parse_event(value):
    """Vraca dogadjaj (dict) ili baca ValueError ako poruka nije ispravna."""
    require(value is not None, "prazna poruka")
    event = json.loads(value)  # neispravan JSON takodje baca ValueError
    require(isinstance(event, dict), "poruka nije JSON objekat")

    for field in ["event_id", "event_type", "timestamp", "order_id", "payload"]:
        require(field in event, f"nedostaje polje '{field}'")
    for field in ["event_id", "event_type", "timestamp", "order_id"]:
        require(isinstance(event[field], str) and event[field], f"'{field}' mora biti tekst")

    uuid.UUID(event["event_id"])                  # ValueError ako nije UUID
    datetime.fromisoformat(event["timestamp"])    # ValueError ako nije datum

    require(event["event_type"] in PAYLOAD_FIELDS, "nepoznat event_type")
    payload = event["payload"]
    require(isinstance(payload, dict), "payload mora biti objekat")
    for field in PAYLOAD_FIELDS[event["event_type"]]:
        require(field in payload, f"nedostaje payload.{field}")
    require(isinstance(payload["customer"], str), "customer mora biti tekst")
    require(positive_number(payload["total"]), "total mora biti pozitivan broj")

    if event["event_type"] == "ORDER_CREATED":
        items = payload["items"]
        require(isinstance(items, list) and items, "items mora biti neprazna lista")
        for item in items:
            require(isinstance(item, dict), "stavka mora biti objekat")
            for field in ITEM_FIELDS:
                require(field in item, f"stavka nema polje '{field}'")
            require(isinstance(item["product"], str), "product mora biti tekst")
            require(type(item["quantity"]) is int and item["quantity"] > 0,
                    "quantity mora biti pozitivan ceo broj")
            require(positive_number(item["price"]), "price mora biti pozitivan broj")
    return event
