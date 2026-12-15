import argparse
import json
from urllib.parse import quote
import requests
from kafka import KafkaConsumer

WEBHDFS_URL = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "root"


def _webhdfs_endpoint(hdfs_path: str) -> str:
    clean_path = "/" + hdfs_path.strip("/")
    encoded_path = "/".join(quote(part, safe="") for part in clean_path.split("/"))
    return f"{WEBHDFS_URL}{encoded_path}"


def _sanitize_segment(value: str | None, fallback: str = "Unknown") -> str:
    if not value or not str(value).strip():
        return fallback
    return str(value).strip().replace("/", "_")


def ensure_hdfs_dir(hdfs_dir: str) -> None:

    resp = requests.put(
        _webhdfs_endpoint(hdfs_dir),
        params={"op": "MKDIRS", "user.name": HDFS_USER},
        timeout=10,
    )
    resp.raise_for_status()


def hdfs_file_exists(hdfs_path: str) -> bool:
    resp = requests.get(
        _webhdfs_endpoint(hdfs_path),
        params={"op": "GETFILESTATUS", "user.name": HDFS_USER},
        timeout=10,
    )
    if resp.status_code == 404:
        return False
    resp.raise_for_status()
    return True


def write_new_hdfs_file(hdfs_path: str, content_bytes: bytes) -> None:
    init_resp = requests.put(
        _webhdfs_endpoint(hdfs_path),
        params={"op": "CREATE", "overwrite": "true", "user.name": HDFS_USER},
        allow_redirects=False,
        timeout=10,
    )
    if init_resp.status_code not in (201, 307):
        init_resp.raise_for_status()

    redirect_url = init_resp.headers["Location"]
    put_resp = requests.put(
        redirect_url,
        data=content_bytes,
        headers={"Content-Type": "application/octet-stream"},
        timeout=15,
    )
    put_resp.raise_for_status()


def append_alert_to_hdfs(hdfs_path: str, record: dict) -> None:
    """Ajoute une ligne JSON dans /hdfs-data/{country}/{city}/alerts.json via WebHDFS."""
    parent_dir = "/" + "/".join(hdfs_path.strip("/").split("/")[:-1])
    ensure_hdfs_dir(parent_dir)

    line_bytes = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")

    if not hdfs_file_exists(hdfs_path):
        write_new_hdfs_file(hdfs_path, line_bytes)
        return

    # 1. Tentative d'append WebHDFS natif
    endpoint = _webhdfs_endpoint(hdfs_path)
    init_resp = requests.post(
        endpoint,
        params={"op": "APPEND", "user.name": HDFS_USER},
        allow_redirects=False,
        timeout=10,
    )
    if init_resp.status_code == 307:
        append_resp = requests.post(
            init_resp.headers["Location"],
            data=line_bytes,
            headers={"Content-Type": "application/octet-stream"},
            timeout=15,
        )
        if append_resp.ok:
            return

    # 2. Repli automatique (lecture + réécriture) sur cluster HDFS mono-DataNode
    read_resp = requests.get(
        endpoint,
        params={"op": "OPEN", "user.name": HDFS_USER},
        timeout=15,
    )
    read_resp.raise_for_status()
    write_new_hdfs_file(hdfs_path, read_resp.content + line_bytes)


def is_active_alert(record: dict) -> bool:
    return record.get("wind_alert_level") in ("level_1", "level_2") or record.get(
        "heat_alert_level"
    ) in ("level_1", "level_2")


def consume_and_store_hdfs(
    topic: str = "weather_transformed",
    bootstrap_servers: str = "kafka:9092",
    base_dir: str = "/hdfs-data",
    include_level_0: bool = False,
    max_messages: int | None = None,
) -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="hdfs-alerts-archiver",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(
        f"Consommateur HDFS démarré sur '{topic}' -> {base_dir}/{{country}}/{{city}}/alerts.json "
        f"(include_level_0={include_level_0})...",
        flush=True,
    )
    processed = 0
    try:
        for message in consumer:
            record = message.value
            processed += 1

            if not include_level_0 and not is_active_alert(record):
                print(
                    f"[Ignoré level_0] {record.get('city')} ({record.get('country')}) | "
                    f"vent={record.get('wind_alert_level')}, chaleur={record.get('heat_alert_level')}",
                    flush=True,
                )
            else:
                country = _sanitize_segment(record.get("country"))
                city = _sanitize_segment(record.get("city"))
                hdfs_path = f"{base_dir.rstrip('/')}/{country}/{city}/alerts.json"
                append_alert_to_hdfs(hdfs_path, record)
                print(
                    f"[HDFS OK] {hdfs_path} <- vent={record.get('wind_alert_level')}, "
                    f"chaleur={record.get('heat_alert_level')}",
                    flush=True,
                )

            if max_messages is not None and processed >= max_messages:
                break
    except KeyboardInterrupt:
        print("\nArrêt du consommateur HDFS.", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Consommateur Kafka weather_transformed -> HDFS (/hdfs-data/{country}/{city}/alerts.json)"
    )
    parser.add_argument("--topic", default="weather_transformed")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--base-dir", default="/hdfs-data")
    parser.add_argument(
        "--include-level-0",
        action="store_true",
        help="Sauvegarde aussi les messages sans alerte (level_0)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Nombre max de messages à consommer avant arrêt (utile pour un test en cellule)",
    )
    args = parser.parse_args()

    consume_and_store_hdfs(
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        base_dir=args.base_dir,
        include_level_0=args.include_level_0,
        max_messages=args.max_messages,
    )