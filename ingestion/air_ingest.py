import json
from datetime import datetime
import requests
from confluent_kafka import Producer
from zoneinfo import ZoneInfo
from locations import LOCATIONS


def get_redpanda_producer():
    return Producer({"bootstrap.servers": "redpanda:9092"})


def publish_to_redpanda(data):
    p = get_redpanda_producer()
    p.produce("air_quality_raw", json.dumps(data).encode())
    p.flush()
    print(
        f"[Redpanda] Published air_quality_raw city={data['_meta']['city']}",
        flush=True
    )


def build_air_quality_api(loc):
    return (
        "https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={loc['latitude']}"
        f"&longitude={loc['longitude']}"
        "&hourly=pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,"
        "sulphur_dioxide,ozone,us_aqi"
        f"&timezone={loc['timezone']}"
    )


def fetch_air_quality_snapshot(loc):
    url = build_air_quality_api(loc)
    tz = ZoneInfo(loc["timezone"])

    res = requests.get(url, timeout=10)
    res.raise_for_status()
    payload = res.json()

    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])

    if not times:
        raise ValueError("No air quality data returned")

    parsed_times = [
        datetime.fromisoformat(t).replace(tzinfo=tz)
        for t in times
    ]

    now = datetime.now(tz)

    valid = [
        (i, t) for i, t in enumerate(parsed_times)
        if t <= now
    ]

    if not valid:
        raise ValueError("No past air quality data available")

    idx, ts = max(valid, key=lambda x: x[1])

    snapshot = {
        "latitude": payload.get("latitude"),
        "longitude": payload.get("longitude"),
        "timezone": payload.get("timezone"),
        "timestamp_api": ts.isoformat(),

        "pm2_5": hourly["pm2_5"][idx],
        "pm10": hourly["pm10"][idx],
        "carbon_monoxide": hourly["carbon_monoxide"][idx],
        "nitrogen_dioxide": hourly["nitrogen_dioxide"][idx],
        "sulphur_dioxide": hourly["sulphur_dioxide"][idx],
        "ozone": hourly["ozone"][idx],
        "us_aqi": hourly["us_aqi"][idx],
    }

    # Attach metadata
    snapshot["_meta"] = {
        "city": loc["city"],
        "name": loc["name"],
        "latitude": loc["latitude"],
        "longitude": loc["longitude"],
        "ingest_time": datetime.utcnow().isoformat()
    }

    return snapshot


def ingest_air_quality():
    """
    Ingest air quality snapshot for multiple cities
    """
    for loc in LOCATIONS:
        data = fetch_air_quality_snapshot(loc)

        publish_to_redpanda(data)

        print(
            f"[Ingest AQ] city={loc['city']} "
            f"api_ts={data['timestamp_api']}",
            flush=True
        )


if __name__ == "__main__":
    ingest_air_quality()
