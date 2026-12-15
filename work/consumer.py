import argparse
import json
from kafka import KafkaConsumer


def consume_messages(topic: str, bootstrap_servers: str = "kafka:9092") -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="weather-consumer-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"Écoute sur '{topic}' ({bootstrap_servers})...", flush=True)
    try:
        for message in consumer:
            print(f"[Offset {message.offset}] {message.value}", flush=True)
    except KeyboardInterrupt:
        print("\nArrêt du consommateur.", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("topic", help="Nom du topic Kafka")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    args = parser.parse_args()
    consume_messages(args.topic, args.bootstrap_servers)