from flask import Flask, jsonify, request
import os, time, json, atexit
import mysql.connector
from kafka import KafkaProducer

app = Flask(__name__)

# --- Config (envs with sane defaults) ---
DB_HOST = os.environ.get("DB_HOST", "db")
DB_USER = os.environ.get("DB_USER", "root")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "rootpass")
DB_NAME = os.environ.get("DB_NAME", "flaskdb")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "customers")

# --- MySQL helpers ---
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
            c = get_conn(); c.close()
            print(f"[startup] DB ready (attempt {i})")
            return
        except Exception as e:
            last = e
            print(f"[startup] DB not ready (attempt {i}/{max_attempts}): {e}")
            time.sleep(delay)
    raise RuntimeError(f"DB not reachable: {last}")

def init_db():
    conn = get_conn(); cur = conn.cursor()
    cur.execute("""
      CREATE TABLE IF NOT EXISTS customers (
        id INT AUTO_INCREMENT PRIMARY KEY,
        name VARCHAR(100) NOT NULL,
        email VARCHAR(120) NOT NULL,
        phone VARCHAR(40) NOT NULL,
        address VARCHAR(255) NOT NULL,
        notes VARCHAR(255) NULL
      )
    """)
    conn.commit(); cur.close(); conn.close()

# --- Kafka producer (global) ---
producer = None

def make_producer():
    # Retry until Kafka is up (works with Redpanda)
    for i in range(1, 61):
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=10,
                retries=5,
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000,
            )
            print(f"[startup] Kafka producer ready (attempt {i})")
            return p
        except Exception as e:
            print(f"[startup] Kafka not ready (attempt {i}/60): {e}")
            time.sleep(2)
    raise RuntimeError("Kafka producer could not connect")

def close_producer():
    global producer
    try:
        if producer:
            producer.flush(2)
            producer.close(2)
            print("[shutdown] Kafka producer closed")
    except Exception as _:
        pass

atexit.register(close_producer)

# --- Routes ---
@app.route("/api/customers", methods=["POST"])
def create_customer():
    data = request.get_json(silent=True) or {}
    required = ["name", "email", "phone", "address", "notes"]
    missing = [k for k in required if not data.get(k)]
    if missing:
        return jsonify({"ok": False, "error": "Missing: " + ", ".join(missing)}), 400

    try:
        # Publish to Kafka; the worker will persist to MySQL
        future = producer.send(KAFKA_TOPIC, data)
        future.get(timeout=5)  # surface send errors quickly
        return jsonify({"ok": True, "queued": True}), 202
    except Exception as e:
        return jsonify({"ok": False, "error": f"Kafka error: {e}"}), 500

@app.route("/api/customers", methods=["GET"])
def list_customers():
    conn = get_conn()
    cur = conn.cursor(dictionary=True)
    cur.execute("SELECT id,name,email,phone,address,notes FROM customers ORDER BY id DESC")
    rows = cur.fetchall()
    cur.close(); conn.close()
    return jsonify(rows)

@app.route("/health")
def health():
    try:
        c = get_conn(); c.close()
        return jsonify({"ok": True}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/health/kafka")
def health_kafka():
    try:
        meta = producer.partitions_for(KAFKA_TOPIC)  # triggers metadata fetch
        return jsonify({"ok": True, "topic": KAFKA_TOPIC, "partitions": sorted(list(meta or []))}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500

@app.route("/")
def home():
    return "Flask backend running!"

# --- Main ---
if __name__ == "__main__":
    wait_for_db()
    init_db()
    producer = make_producer()
    app.run(host="0.0.0.0", port=5000)
