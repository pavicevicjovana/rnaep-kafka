# config.py - podesavanja iz environment varijabli (ili iz .env fajla)
import os

from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_ORDERS = os.getenv("TOPIC_ORDERS", "orders")
TOPIC_STATUS = os.getenv("TOPIC_STATUS", "order-status")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "orders-dlq")
DB_PATH = os.getenv("DB_PATH", "velura.db")
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://localhost:8000")
