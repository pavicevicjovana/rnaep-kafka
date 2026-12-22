# dlq.py - slanje neispravne poruke u Dead Letter Queue topic
import json
from datetime import datetime, timezone

from config import TOPIC_DLQ


def send_to_dlq(producer, msg, error):
    record = {
        "error": str(error),
        "source_topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "original_message": (msg.value() or b"").decode("utf-8", errors="replace"),
    }
    producer.produce(TOPIC_DLQ, key=msg.key(), value=json.dumps(record))
    producer.flush()  # sacekaj da poruka stigne pre nego sto potvrdimo offset
    print("NEISPRAVNA poruka poslata u DLQ:", error)
