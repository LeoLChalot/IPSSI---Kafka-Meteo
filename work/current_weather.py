import argparse
import json
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_current_weather(latitude: float, longitude: float) -> dict:
    response = requests.get(
        OPEN_METEO_URL,
        params={"latitude": latitude, "longitude": longitude, "current_weather": True},
        timeout=10,
    )
    response.raise_for_status()
    data = response.json()
    return {
        "latitude": data.get("latitude", latitude),
        "longitude": data.get("longitude", longitude),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "current_weather": data.get("current_weather", {}),
    }


def current_weather(
    latitude: float,
    longitude: float,
    topic: str = "weather_stream",
    bootstrap_servers: str = "kafka:9092",
    interval: int = 10,
) -> None:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    try:
        while True:
            payload = fetch_current_weather(latitude, longitude)
            producer.send(topic, value=payload)
            producer.flush()
            print(f"Envoyé : {payload}", flush=True)
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nArrêt du producteur.", flush=True)
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("latitude", type=float)
    parser.add_argument("longitude", type=float)
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--interval", type=int, default=10)
    args = parser.parse_args()
    current_weather(
        args.latitude, args.longitude, args.topic, args.bootstrap_servers, args.interval
    )