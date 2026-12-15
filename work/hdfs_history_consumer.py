"""Consommateur Kafka -> HDFS pour l'historique météo brut.

    python hdfs_history_consumer.py
    python hdfs_history_consumer.py --max-messages 5000

Écrit /hdfs-data/{country}/{city}/weather_history_raw/data.json (JSON lines).
Un tampon limite les réécritures HDFS (1 flush tous les 500 messages).
"""
import argparse
import json
from collections import defaultdict
from urllib.parse import quote

import requests
from kafka import KafkaConsumer

WEBHDFS_URL = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "root"
FLUSH_EVERY = 500


def _url(path: str) -> str:
    clean = "/" + path.strip("/")
    return WEBHDFS_URL + "/".join(quote(p, safe="") for p in clean.split("/"))


def _ensure_dir(hdfs_dir: str) -> None:
    requests.put(_url(hdfs_dir), params={"op": "MKDIRS", "user.name": HDFS_USER}, timeout=10).raise_for_status()


def _read(hdfs_path: str) -> str:
    r = requests.get(_url(hdfs_path), params={"op": "OPEN", "user.name": HDFS_USER}, timeout=60)
    if r.status_code == 404:
        return ""
    r.raise_for_status()
    return r.text


def _write(hdfs_path: str, content: str) -> None:
    r = requests.put(
        _url(hdfs_path),
        params={"op": "CREATE", "overwrite": "true", "user.name": HDFS_USER},
        allow_redirects=False,
        timeout=10,
    )
    r.raise_for_status()
    put = requests.put(
        r.headers["Location"],
        data=content.encode("utf-8"),
        headers={"Content-Type": "application/octet-stream"},
        timeout=60,
    )
    put.raise_for_status()


class HistoryBuffer:
    """Tampon de lignes JSON par (country, city) avant écriture HDFS."""

    def __init__(self, base_dir: str):
        self.base_dir = base_dir.rstrip("/")
        self.buffers = defaultdict(list)

    @staticmethod
    def _clean(value, fallback="Unknown"):
        return str(value or fallback).strip().replace("/", "_") or fallback

    def add(self, record: dict) -> None:
        key = (self._clean(record.get("country")), self._clean(record.get("city")))
        self.buffers[key].append(json.dumps(record, ensure_ascii=False))

    def pending(self) -> int:
        return sum(len(v) for v in self.buffers.values())

    def flush(self) -> None:
        for (country, city), lines in list(self.buffers.items()):
            if not lines:
                continue
            path = f"{self.base_dir}/{country}/{city}/weather_history_raw/data.json"
            _ensure_dir("/" + "/".join(path.strip("/").split("/")[:-1]))
            content = _read(path) + "\n".join(lines) + "\n"
            _write(path, content)
            print(f"[HDFS] {path} (+{len(lines)} lignes)", flush=True)
            self.buffers[(country, city)] = []


def consume_history(topic: str, bootstrap_servers: str, base_dir: str, max_messages=None) -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="hdfs-history-archiver",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    buffer = HistoryBuffer(base_dir)
    print(
        f"Consommateur historique démarré sur '{topic}' -> "
        f"{base_dir}/{{country}}/{{city}}/weather_history_raw/data.json",
        flush=True,
    )
    processed = 0
    try:
        for message in consumer:
            buffer.add(message.value)
            processed += 1
            if buffer.pending() >= FLUSH_EVERY:
                buffer.flush()
            if max_messages is not None and processed >= max_messages:
                break
    except KeyboardInterrupt:
        print("\nArrêt demandé.", flush=True)
    finally:
        buffer.flush()
        consumer.close()
    print(f"Terminé : {processed} messages traités.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Consommateur Kafka weather_history_raw -> HDFS (JSON lines)"
    )
    parser.add_argument("--topic", default="weather_history_raw")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--base-dir", default="/hdfs-data")
    parser.add_argument("--max-messages", type=int, default=None)
    args = parser.parse_args()
    consume_history(args.topic, args.bootstrap_servers, args.base_dir, args.max_messages)

