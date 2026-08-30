#!/usr/bin/env python3
"""Inspecte ou rejoue explicitement les enveloppes de la DLQ Kafka."""

import argparse
import json
import os

from kafka import KafkaConsumer, KafkaProducer


def arguments():
    parser = argparse.ArgumentParser(description="Inspection/rejeu contrôlé de la DLQ")
    parser.add_argument("--execute", action="store_true", help="republier (sinon dry-run)")
    parser.add_argument("--max-messages", type=int, default=100)
    return parser.parse_args()


def main():
    args = arguments()
    broker = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    input_topic = os.getenv("TOPIC_IN", "crypto-prices")
    consumer = KafkaConsumer(
        os.getenv("TOPIC_DLQ", "dead-letter-queue"), bootstrap_servers=broker,
        group_id=os.getenv("DLQ_REPLAY_GROUP", "dlq-replay-v1"), auto_offset_reset="earliest",
        enable_auto_commit=False, consumer_timeout_ms=5000,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=broker, acks="all",
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    count = 0
    for record in consumer:
        envelope = record.value
        print(json.dumps(envelope, ensure_ascii=False))
        if args.execute and envelope.get("replayable") and isinstance(envelope.get("original_message"), dict):
            original = envelope["original_message"]
            key = original.get("symbol") or original.get("crypto_id", "unknown")
            producer.send(input_topic, key=key.encode(), value=original).get(timeout=10)
            consumer.commit()
        count += 1
        if count >= args.max_messages:
            break
    producer.close()
    consumer.close()


if __name__ == "__main__":
    main()
