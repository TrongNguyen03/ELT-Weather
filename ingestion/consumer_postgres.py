import json
from datetime import datetime
from confluent_kafka import Consumer
import psycopg2

PG_CONN = {
    "host": "postgres",
    "database": "weather",
    "user": "postgres",
    "password": "secret"
}

TOPICS = ["weather_raw", "air_quality_raw"]


def get_consumer(group_id="postgres_group", auto_reset="earliest"):
    c = Consumer({
        "bootstrap.servers": "redpanda:9092",
        "group.id": group_id,
        "auto.offset.reset": auto_reset,
        "enable.auto.commit": False
    })
    c.subscribe(TOPICS)
    return c


def get_pg_connection():
    return psycopg2.connect(**PG_CONN)


def ensure_tables():
    conn = get_pg_connection()
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw_weather (
            id SERIAL PRIMARY KEY,
            city TEXT NOT NULL,
            timestamp_api TIMESTAMP NOT NULL,
            ingest_time TIMESTAMPTZ DEFAULT NOW(),
            raw JSONB,
            UNIQUE (city, timestamp_api)
        );
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw_air_quality (
            id SERIAL PRIMARY KEY,
            city TEXT NOT NULL,
            timestamp_api TIMESTAMP NOT NULL,
            ingest_time TIMESTAMPTZ DEFAULT NOW(),
            raw JSONB,
            UNIQUE (city, timestamp_api)
        );
    """)

    conn.commit()
    cur.close()
    conn.close()


def extract_weather_ts(data):
    return datetime.fromisoformat(
        data.get("current_weather", {}).get("time")
    )


def extract_air_quality_ts(data):
    return datetime.fromisoformat(
        data.get("timestamp_api")
    )


def save(topic, data):
    meta = data.get("_meta", {})
    city = meta.get("city")

    if not city:
        print("[Postgres] Skip record without city", flush=True)
        return

    if topic == "weather_raw":
        ts = extract_weather_ts(data)
        table = "raw_weather"
    elif topic == "air_quality_raw":
        ts = extract_air_quality_ts(data)
        table = "raw_air_quality"
    else:
        return

    if ts is None:
        print(f"[Postgres] Skip {topic}: no timestamp", flush=True)
        return

    conn = get_pg_connection()
    cur = conn.cursor()

    cur.execute(
        f"""
        INSERT INTO {table} (city, timestamp_api, raw)
        VALUES (%s, %s, %s)
        ON CONFLICT (city, timestamp_api) DO NOTHING;
        """,
        (city, ts, json.dumps(data))
    )

    conn.commit()
    cur.close()
    conn.close()

    print(
        f"[Postgres] Upsert {table} city={city} ts={ts}",
        flush=True
    )


def consume_batch(max_messages=50, timeout_sec=30):
    ensure_tables()
    consumer = get_consumer()

    print("[Postgres] Consumer started...", flush=True)

    count = 0
    start = datetime.utcnow()

    try:
        while count < max_messages:
            msg = consumer.poll(1.0)

            if msg is None:
                if (datetime.utcnow() - start).total_seconds() > timeout_sec:
                    break
                continue

            if msg.error():
                print("[Postgres] Kafka error:", msg.error(), flush=True)
                continue

            topic = msg.topic()
            data = json.loads(msg.value().decode())

            save(topic, data)

            consumer.commit(message=msg)
            count += 1

    finally:
        consumer.close()
        print(f"[Postgres] Batch done ({count} messages).", flush=True)


if __name__ == "__main__":
    consume_batch()
