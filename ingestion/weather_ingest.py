import json
from datetime import datetime
import requests
from confluent_kafka import Producer

from locations import LOCATIONS


def get_redpanda_producer():
    return Producer({"bootstrap.servers": "redpanda:9092"})


def publish_to_redpanda(data):
    p = get_redpanda_producer()
    p.produce("weather_raw", json.dumps(data).encode())
    p.flush()
    print(
        f"[Redpanda] Published weather_raw city={data['_meta']['city']}",
        flush=True
    )


def fetch_weather(lat, lon):
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        "&current_weather=true"
    )
    res = requests.get(url, timeout=10)
    res.raise_for_status()
    return res.json()


def ingest_weather():
    """
    Ingest weather for multiple cities
    - Fetch from Open-Meteo
    - Attach city metadata
    - Publish to Redpanda only
    """
    for loc in LOCATIONS:
        data = fetch_weather(loc["latitude"], loc["longitude"])

        # Attach metadata for downstream
        data["_meta"] = {
            "city": loc["city"],
            "name": loc["name"],
            "latitude": loc["latitude"],
            "longitude": loc["longitude"],
            "ingest_time": datetime.utcnow().isoformat()
        }

        publish_to_redpanda(data)

        print(
            f"[Ingest Weather] city={loc['city']} done",
            flush=True
        )


if __name__ == "__main__":
    ingest_weather()
