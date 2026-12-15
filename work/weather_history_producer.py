"""Producteur Kafka de séries météo historiques (API archive Open-Meteo).

Exemples :
    python weather_history_producer.py Paris France
    python weather_history_producer.py Paris France --start-date 2016-01-01 --end-date 2025-12-31
"""
import argparse
import json
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

DAILY_FIELDS = [
    "temperature_2m_mean", "temperature_2m_max", "temperature_2m_min",
    "wind_speed_10m_mean", "wind_speed_10m_max", "wind_gusts_10m_max",
    "precipitation_sum", "weather_code",
]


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
        r for r in results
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


def fetch_history(location: dict, start_date: str, end_date: str) -> dict:
    response = requests.get(
        ARCHIVE_URL,
        params={
            "latitude": location["latitude"],
            "longitude": location["longitude"],
            "start_date": start_date,
            "end_date": end_date,
            "daily": ",".join(DAILY_FIELDS),
            "timezone": "UTC",
        },
        timeout=60,
    )
    response.raise_for_status()
    data = response.json()
    if "daily" not in data:
        raise ValueError(f"Réponse archive inattendue : {data}")
    return data["daily"]


def weather_history(city: str, country: str, topic: str, bootstrap_servers: str,
                    start_date: str, end_date: str) -> None:
    location = geocode_city(city, country)
    print(f"Localisation : {location['city']} ({location['region']}, {location['country']})")
    print(f"Téléchargement de l'historique {start_date} -> {end_date} ...")
    daily = fetch_history(location, start_date, end_date)
    dates = daily["time"]
    print(f"{len(dates)} jours récupérés, envoi vers le topic '{topic}'...")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    sent = 0
    try:
        for i, day in enumerate(dates):
            payload = {
                "city": location["city"],
                "country": location["country"],
                "country_code": location["country_code"],
                "region": location["region"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "date": day,
                "temperature_mean": daily["temperature_2m_mean"][i],
                "temperature_max": daily["temperature_2m_max"][i],
                "temperature_min": daily["temperature_2m_min"][i],
                "wind_speed_mean_kmh": daily["wind_speed_10m_mean"][i],
                "wind_speed_max_kmh": daily["wind_speed_10m_max"][i],
                "wind_gust_max_kmh": daily["wind_gusts_10m_max"][i],
                "precipitation_sum_mm": daily["precipitation_sum"][i],
                "weather_code": daily["weather_code"][i],
                "fetched_at": datetime.now(timezone.utc).isoformat(),
            }
            producer.send(topic, value=payload)
            sent += 1
            if sent % 500 == 0:
                producer.flush()
                print(f"  {sent}/{len(dates)} messages envoyés...", flush=True)
        producer.flush()
    except KeyboardInterrupt:
        print("\nEnvoi interrompu.", flush=True)
    finally:
        producer.close()
    print(f"Terminé : {sent} messages envoyés sur '{topic}'.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Producteur Kafka d'historique météo (API archive Open-Meteo)"
    )
    parser.add_argument("city", help="Nom de la ville (ex: Paris)")
    parser.add_argument("country", help="Nom du pays ou code ISO-2 (ex: France ou FR)")
    parser.add_argument("--topic", default="weather_history_raw")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--start-date", default="2016-01-01")
    parser.add_argument("--end-date", default="2025-12-31")
    args = parser.parse_args()
    weather_history(args.city, args.country, args.topic, args.bootstrap_servers,
                    args.start_date, args.end_date)

