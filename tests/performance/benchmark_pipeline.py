"""Benchmark reproductible Kafka -> consumer -> PostgreSQL."""

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import psycopg2

from kafka import KafkaProducer


def arguments():
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=1000)
    parser.add_argument("--timeout", type=int, default=180)
    return parser.parse_args()


def main():
    args = arguments()
    run_id = f"perf-{uuid.uuid4().hex[:10]}"
    broker = os.getenv("TEST_KAFKA_BOOTSTRAP", "localhost:9092")
    database_url = os.getenv("TEST_DATABASE_URL", "postgresql://airflow:airflow@localhost:5432/cryptowatch_db")
    producer = KafkaProducer(
        bootstrap_servers=broker,
        acks="all",
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    base_time = datetime.now(timezone.utc)
    started = time.perf_counter()
    for index in range(args.messages):
        payload = {
            "crypto_id": f"{run_id}-{index % 10}",
            "symbol": "PERF",
            "price_usd": 100 + index / 100,
            "volume_24h": index,
            "timestamp": (base_time + timedelta(microseconds=index)).isoformat(),
            "source": "performance-test",
        }
        producer.send("crypto-prices", value=payload)
    producer.flush(timeout=30)
    publish_seconds = time.perf_counter() - started
    producer.close()

    received = 0
    deadline = time.monotonic() + args.timeout
    connection = psycopg2.connect(database_url)
    try:
        while time.monotonic() < deadline:
            with connection.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM crypto_prices WHERE crypto_id LIKE %s", (f"{run_id}%",))
                received = cursor.fetchone()[0]
            if received >= args.messages:
                break
            time.sleep(1)
    finally:
        connection.close()

    total_seconds = time.perf_counter() - started
    result = {
        "run_id": run_id,
        "sent": args.messages,
        "stored": received,
        "errors": args.messages - received,
        "publish_seconds": round(publish_seconds, 3),
        "publish_messages_per_second": round(args.messages / publish_seconds, 2),
        "end_to_end_seconds": round(total_seconds, 3),
        "end_to_end_messages_per_second": round(received / total_seconds, 2),
    }
    print(json.dumps(result, indent=2))
    if received != args.messages:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
