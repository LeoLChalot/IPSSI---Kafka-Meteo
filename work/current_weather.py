import argparse
import json
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def geocode_city(city: str, country: str) -> dict:
    """Résout (city, country) via l'API Open-Meteo Geocoding."""
    country_clean = country.strip()
    params = {"name": city, "count": 10, "language": "en", "format": "json"}
    if len(country_clean) == 2:
        params["countryCode"] = country_clean.upper()

    response = requests.get(GEOCODING_URL, params=params, timeout=10)
    response.raise_for_status()
    results = response.json().get("results") or []

    target = country_clean.lower()
    matched = [
        r
        for r in results
        if r.get("country", "").lower() == target
        or r.get("country_code", "").lower() == target
    ]

    if not matched:
        fallback = requests.get(
            GEOCODING_URL,
            params={"name": f"{city}, {country}", "count": 5, "language": "en", "format": "json"},
            timeout=10,
        )
        fallback.raise_for_status()
        matched = fallback.json().get("results") or results

    if not matched:
        raise ValueError(f"Localisation introuvable pour '{city}', '{country}'.")

    best = matched[0]
    return {
        "city": best.get("name", city),
        "country": best.get("country", country),
        "country_code": best.get("country_code", ""),
        "region": best.get("admin1", "Unknown"),
        "latitude": best["latitude"],
        "longitude": best["longitude"],
    }


def fetch_current_weather(location: dict) -> dict:
    response = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "current_weather": True,
        },
        timeout=10,
    )
    response.raise_for_status()
    data = response.json()
    return {
        "city": location["city"],
        "country": location["country"],
        "country_code": location["country_code"],
        "region": location["region"],
        "latitude": data.get("latitude", location["latitude"]),
        "longitude": data.get("longitude", location["longitude"]),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "current_weather": data.get("current_weather", {}),
    }


def current_weather(
    city: str,
    country: str,
    topic: str = "weather_stream",
    bootstrap_servers: str = "kafka:9092",
    interval: int = 10,
) -> None:
    location = geocode_city(city, country)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(
        f"Streaming météo démarré pour {location['city']} ({location['region']}, {location['country']}) "
        f"[{location['latitude']}, {location['longitude']}] -> '{topic}'...",
        flush=True,
    )
    try:
        while True:
            payload = fetch_current_weather(location)
            producer.send(topic, value=payload)
            producer.flush()
            print(f"Envoyé : {payload}", flush=True)
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nArrêt du producteur météo.", flush=True)
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Producteur Kafka météo Open-Meteo avec géocodage ville/pays"
    )
    parser.add_argument("city", help="Nom de la ville (ex: Paris)")
    parser.add_argument("country", help="Nom du pays ou code ISO-2 (ex: France ou FR)")
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--interval", type=int, default=10, help="Secondes entre deux appels")
    args = parser.parse_args()

    current_weather(
        city=args.city,
        country=args.country,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        interval=args.interval,
    )
