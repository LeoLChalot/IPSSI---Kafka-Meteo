import argparse
import json
from kafka import KafkaConsumer


def consume_messages(
    topic: str,
    bootstrap_servers: str = "kafka:9092",
    max_messages: int | None = None,
) -> None:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=f"consumer-{topic}",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"Écoute en temps réel sur '{topic}' ({bootstrap_servers})...", flush=True)
    count = 0
    try:
        for message in consumer:
            print(
                f"[Partition {message.partition} | Offset {message.offset}] {message.value}",
                flush=True,
            )
            count += 1
            if max_messages is not None and count >= max_messages:
                break
    except KeyboardInterrupt:
        print("\nArrêt du consommateur.", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consommateur Kafka temps réel")
    parser.add_argument("topic", help="Nom du topic Kafka à lire")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Arrête après N messages (utile pour un test rapide en cellule)",
    )
    args = parser.parse_args()
    consume_messages(args.topic, args.bootstrap_servers, args.max_messages)
