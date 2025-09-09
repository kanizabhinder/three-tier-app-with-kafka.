import os
import time
import json
import signal
import sys
from kafka import KafkaConsumer, TopicPartition
import mysql.connector

DB_HOST = os.environ.get("DB_HOST", "db")
DB_USER = os.environ.get("DB_USER", "root")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "rootpass")
DB_NAME = os.environ.get("DB_NAME", "flaskdb")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "customers")
GROUP_ID = os.environ.get("GROUP_ID", "customer-writer")

SHUTDOWN = False


def _log(msg):
    print(f"[worker] {msg}", flush=True)


def get_conn():
    return mysql.connector.connect(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        connection_timeout=5,
    )


def wait_for_db(max_attempts=60, delay=2):
    last = None
    for i in range(1, max_attempts + 1):
        try:
            c = get_conn()
            c.close()
            _log(f"DB ready (attempt {i})")
            return
        except Exception as e:
            last = e
            _log(f"DB not ready (attempt {i}/{max_attempts}): {e}")
            time.sleep(delay)
    raise RuntimeError(f"DB not reachable: {last}")


def ensure_table():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS customers (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            email VARCHAR(120) NOT NULL,
            phone VARCHAR(40) NOT NULL,
            address VARCHAR(255) NOT NULL,
            notes VARCHAR(255) NULL
        )
        """
    )
    conn.commit()
    cur.close()
    conn.close()


def make_consumer():
    last = None
    for i in range(1, 61):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id=GROUP_ID,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                enable_auto_commit=True,         # simple mode for this demo
                auto_offset_reset="earliest",
                session_timeout_ms=10000,
                heartbeat_interval_ms=3000,
                request_timeout_ms=30000,
                api_version_auto_timeout_ms=5000,
                max_poll_records=50,
            )
            _log(f"Kafka consumer ready (attempt {i})")
            return consumer
        except Exception as e:
            last = e
            _log(f"Kafka not ready (attempt {i}/60): {e}")
            time.sleep(2)
    raise RuntimeError(f"Kafka consumer failed to connect: {last}")


def validate_payload(d):
    """Basic schema check; returns (ok, err)."""
    required = ["name", "email", "phone", "address", "notes"]
    missing = [k for k in required if not d.get(k)]
    if missing:
        return False, f"Missing fields: {', '.join(missing)}"
    return True, ""


def handle_sigterm(*_):
    global SHUTDOWN
    SHUTDOWN = True
    _log("SIGTERM received; shutting down...")


def main():
    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    wait_for_db()
    ensure_table()
    consumer = make_consumer()

    _log("Starting consume loop…")
    while not SHUTDOWN:
        try:
            for msg in consumer:
                if SHUTDOWN:
                    break
                data = msg.value or {}
                ok, err = validate_payload(data)
                if not ok:
                    _log(f"Skip invalid message at offset {msg.offset}: {err}; value={data}")
                    continue

                try:
                    conn = get_conn()
                    cur = conn.cursor()
                    cur.execute(
                        "INSERT INTO customers (name,email,phone,address,notes) "
                        "VALUES (%s,%s,%s,%s,%s)",
                        (data["name"], data["email"], data["phone"], data["address"], data["notes"]),
                    )
                    conn.commit()
                    inserted = cur.lastrowid if hasattr(cur, "lastrowid") else "?"
                    cur.close()
                    conn.close()
                    _log(f"Inserted id={inserted} (partition={msg.partition}, offset={msg.offset})")
                except Exception as e:
                    _log(f"DB insert failed (partition={msg.partition}, offset={msg.offset}): {e}; data={data}")
                    time.sleep(1)
        except Exception as e:
            _log(f"Consumer loop error: {e}")
            time.sleep(2)

    try:
        consumer.close()
    except Exception:
        pass
    _log("Stopped cleanly.")


if __name__ == "__main__":
    main()
