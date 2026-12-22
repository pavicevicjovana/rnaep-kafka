# database.py - SQLite baza sa dve tabele: events (istorija) i orders (stanje)
import json
import sqlite3

from config import DB_PATH


def connect():
    db = sqlite3.connect(DB_PATH)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS events (
            event_id   TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            order_id   TEXT NOT NULL,
            timestamp  TEXT NOT NULL,
            payload    TEXT NOT NULL        -- originalni JSON
        );
        CREATE TABLE IF NOT EXISTS orders (
            order_id   TEXT PRIMARY KEY,
            event_id   TEXT NOT NULL,
            event_type TEXT NOT NULL,
            timestamp  TEXT NOT NULL,
            payload    TEXT NOT NULL,       -- originalni JSON
            customer   TEXT NOT NULL,
            total      REAL NOT NULL,
            status     TEXT NOT NULL
        );
    """)
    return db


def save_event(db, event, original):
    """Vraca False ako je dogadjaj vec upisan (idempotentnost)."""
    with db:  # jedna transakcija: upisuje se sve ili nista
        row = (event["event_id"], event["event_type"], event["order_id"],
               event["timestamp"], original)
        cursor = db.execute("INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?, ?)", row)
        if cursor.rowcount == 0:
            return False

        status = event["event_type"].replace("ORDER_", "")  # CREATED, CONFIRMED, CANCELLED
        order = (event["order_id"], event["event_id"], event["event_type"], event["timestamp"],
                 original, event["payload"]["customer"], event["payload"]["total"], status)

        if status == "CREATED":
            # ako je status vec stigao (drugi topic), ne vracamo ga na CREATED
            db.execute("INSERT OR IGNORE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)", order)
        else:
            db.execute("""
                INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    event_id = excluded.event_id, event_type = excluded.event_type,
                    timestamp = excluded.timestamp, payload = excluded.payload,
                    status = excluded.status
            """, order)
    return True
