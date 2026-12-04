import csv
import json
import os
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(env(name, str(default)))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(env(name, str(default)))
    except ValueError:
        return default


BOOTSTRAP = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = env("KAFKA_TOPIC", "ecommerce-events")
MODE = env("PRODUCER_MODE", "replay").lower()
DATASET_PATH = env("PRODUCER_DATASET_PATH", "/data/input/events.csv")
SAMPLE_PATH = env("PRODUCER_SAMPLE_PATH", "/data/sample/sample_events.csv")
SPEED_FACTOR = max(env_float("PRODUCER_SPEED_FACTOR", 100.0), 0.1)
BATCH_SIZE = max(env_int("PRODUCER_BATCH_SIZE", 100), 1)
SLEEP_MS = max(env_int("PRODUCER_SLEEP_MS", 50), 0)
MAX_EVENTS = max(env_int("PRODUCER_MAX_EVENTS", 0), 0)
LOOP = env("PRODUCER_LOOP", "false").strip().lower() in {"1", "true", "yes"}
LOOP_SLEEP_S = max(env_int("PRODUCER_LOOP_SLEEP_SECONDS", 15), 1)


def pick_input_path() -> str:
    if MODE == "sample":
        return SAMPLE_PATH
    if os.path.exists(DATASET_PATH):
        return DATASET_PATH
    return SAMPLE_PATH


def normalize_row(row: dict) -> dict:
    event_time = row.get("event_time") or row.get("eventTime") or ""
    event_type = (row.get("event_type") or row.get("eventType") or "").strip().lower()
    # Basic normalization; keep raw values where possible.
    def to_int(v):
        try:
            return int(float(v))
        except Exception:
            return None

    def to_float(v):
        try:
            return float(v)
        except Exception:
            return None

    payload = {
        "event_time": event_time,
        "event_type": event_type,
        "product_id": to_int(row.get("product_id")),
        "category_id": to_int(row.get("category_id")),
        "category_code": row.get("category_code") or None,
        "brand": row.get("brand") or None,
        "price": to_float(row.get("price")),
        "user_id": to_int(row.get("user_id")),
        "user_session": row.get("user_session") or None,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    return payload


def create_producer() -> KafkaProducer:
    last_err = None
    for attempt in range(1, 31):
        try:
            producer = KafkaProducer(
                bootstrap_servers=[s.strip() for s in BOOTSTRAP.split(",") if s.strip()],
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
                linger_ms=50,
                retries=5,
                acks="all",
            )
            print(f"[producer] Connected to Kafka at {BOOTSTRAP}")
            return producer
        except Exception as exc:
            last_err = exc
            print(f"[producer] Kafka not ready (attempt {attempt}/30): {exc}")
            time.sleep(3)
    raise RuntimeError(f"Could not connect to Kafka: {last_err}")


def main() -> None:
    path = pick_input_path()
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"Input file not found: {path}. Place Kaggle CSV at {DATASET_PATH} or provide sample at {SAMPLE_PATH}."
        )

    print(f"[producer] Mode={MODE} path={path} topic={TOPIC} speed_factor={SPEED_FACTOR} batch={BATCH_SIZE}")
    producer = create_producer()

    sent = 0
    while True:
        last_event_ts = None
        with open(path, "r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                event = normalize_row(row)
                if not event.get("event_type") or not event.get("user_id") or not event.get("product_id"):
                    continue

                # Optional replay pacing based on event_time delta / speed factor.
                evt_ts_raw = event.get("event_time")
                evt_ts = None
                if evt_ts_raw:
                    try:
                        evt_ts = datetime.strptime(evt_ts_raw.replace("UTC", "").strip(), "%Y-%m-%d %H:%M:%S")
                    except Exception:
                        pass
                if evt_ts and last_event_ts:
                    delta = (evt_ts - last_event_ts).total_seconds()
                    if delta > 0:
                        time.sleep(min(delta / SPEED_FACTOR, 0.5))
                if evt_ts:
                    last_event_ts = evt_ts

                key = event["user_id"]
                producer.send(TOPIC, key=key, value=event)
                sent += 1

                if sent % BATCH_SIZE == 0:
                    producer.flush()
                    if SLEEP_MS > 0:
                        time.sleep(SLEEP_MS / 1000.0)
                    print(f"[producer] Sent {sent} events")

                if MAX_EVENTS and sent >= MAX_EVENTS:
                    break

        producer.flush()
        if not LOOP or (MAX_EVENTS and sent >= MAX_EVENTS):
            break
        print(f"[producer] Loop enabled, sleeping {LOOP_SLEEP_S}s before next replay (total sent={sent})")
        time.sleep(LOOP_SLEEP_S)

    producer.close()
    print(f"[producer] Done. Total sent: {sent}")


if __name__ == "__main__":
    main()
