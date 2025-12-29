import json
import io
from datetime import datetime
from confluent_kafka import Consumer
from minio import Minio
from minio.error import S3Error

MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS = "admin"
MINIO_SECRET = "password123"
MINIO_BUCKET = "raw"

TOPICS = ["weather_raw", "air_quality_raw"]


def get_consumer(group_id="minio_group", auto_reset="earliest"):
    c = Consumer({
        "bootstrap.servers": "redpanda:9092",
        "group.id": group_id,
        "auto.offset.reset": auto_reset,
        "enable.auto.commit": False
    })
    c.subscribe(TOPICS)
    return c


def get_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS,
        secret_key=MINIO_SECRET,
        secure=False
    )


def ensure_bucket():
    client = get_minio_client()
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)


def object_exists(client, path):
    try:
        client.stat_object(MINIO_BUCKET, path)
        return True
    except S3Error:
        return False


def extract_timestamp(topic, data):
    if topic == "weather_raw":
        return data["current_weather"]["time"]
    elif topic == "air_quality_raw":
        return data["timestamp_api"]
    else:
        return datetime.utcnow().isoformat()


def build_object_path(topic, data):
    meta = data.get("_meta", {})
    city = meta.get("city", "unknown")

    ts = extract_timestamp(topic, data)
    dt = datetime.fromisoformat(ts)

    return (
        f"{topic}/"
        f"city={city}/"
        f"year={dt:%Y}/"
        f"month={dt:%m}/"
        f"day={dt:%d}/"
        f"{ts}.json"
    )


def save_to_minio(topic, data):
    client = get_minio_client()
    path = build_object_path(topic, data)

    if object_exists(client, path):
        print(f"[MinIO] Skip duplicate {path}", flush=True)
        return

    body = json.dumps(data).encode("utf-8")

    client.put_object(
        MINIO_BUCKET,
        path,
        io.BytesIO(body),
        len(body),
        content_type="application/json"
    )

    print(f"[MinIO] Saved {path}", flush=True)


def consume_batch(max_messages=50, timeout_sec=30):
    ensure_bucket()
    consumer = get_consumer()

    print("[MinIO] Consumer started...", flush=True)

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
                print("[MinIO] Kafka error:", msg.error(), flush=True)
                continue

            topic = msg.topic()
            data = json.loads(msg.value().decode())

            save_to_minio(topic, data)

            consumer.commit(message=msg)
            count += 1

    finally:
        consumer.close()
        print(f"[MinIO] Batch done ({count} messages).", flush=True)


if __name__ == "__main__":
    consume_batch()
