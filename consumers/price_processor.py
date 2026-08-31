#!/usr/bin/env python3
"""Consumer Kafka idempotent : validation, enrichissement, alertes, PostgreSQL et DLQ."""

import json
import logging
import os
import time
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal, InvalidOperation

import psycopg2
import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from psycopg2.extras import execute_batch

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s | consumer | %(levelname)s | %(message)s")
logger = logging.getLogger("price_processor")

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_INPUT = os.getenv("TOPIC_IN", "crypto-prices")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", "crypto-alerts")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "dead-letter-queue")
CONSUMER_GROUP = os.getenv("GROUP_ID", "price-processor-v1")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
BATCH_TIMEOUT = int(os.getenv("BATCH_INTERVAL_SEC", "10"))
DB_CONFIG = {
    "host": os.getenv("PG_HOST", "postgres"), "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "cryptowatch_db"), "user": os.getenv("PG_USER", "airflow"),
    "password": os.getenv("PG_PASSWORD", "airflow"),
}
ALERT_THRESHOLDS = {
    "bitcoin_price": float(os.getenv("BITCOIN_PRICE_THRESHOLD", "50000")),
    "high_volatility": float(os.getenv("VOLATILITY_THRESHOLD", "10")),
    "extreme_drop": float(os.getenv("EXTREME_DROP_THRESHOLD", "15")),
    "high_volume": float(os.getenv("HIGH_VOLUME_THRESHOLD", "50000000000")),
}

CONSUMED = Counter("crypto_consumer_messages_total", "Messages Kafka reçus")
ERRORS = Counter("crypto_consumer_errors_total", "Erreurs de traitement")
DLQ_MESSAGES = Counter("crypto_consumer_dlq_messages_total", "Messages envoyés en DLQ")
PROCESSING_TIME = Histogram("crypto_consumer_processing_seconds", "Durée de traitement")
LAST_SUCCESS = Gauge("crypto_consumer_last_success_unixtime", "Dernière insertion réussie")


def sanitize_numeric(value, max_digits=18, decimal_places=8):
    """Convertit une valeur en Decimal compatible avec le NUMERIC SQL ciblé."""
    try:
        number = Decimal(str(value))
        if not number.is_finite():
            return Decimal(0)
        number = number.quantize(Decimal(f"1.{'0' * decimal_places}"), rounding=ROUND_DOWN)
        integer_digits = max(1, number.adjusted() + 1) if number else 1
        return number if integer_digits <= max_digits - decimal_places else Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def safe_int(value):
    try:
        number = Decimal(str(value)).to_integral_value(rounding=ROUND_DOWN)
        return int(max(Decimal(-9223372036854775808), min(number, Decimal(9223372036854775807))))
    except (InvalidOperation, TypeError, ValueError):
        return 0


def parse_ts(value, fallback_now=True):
    if not value:
        if fallback_now:
            return datetime.now(timezone.utc)
        raise ValueError("timestamp absent")
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError) as exc:
        if fallback_now:
            return datetime.now(timezone.utc)
        raise ValueError(f"timestamp ISO-8601 invalide: {value}") from exc


def validate_message(data):
    if not isinstance(data, dict):
        return False, "structure JSON invalide"
    for field in ("crypto_id", "price_usd", "timestamp"):
        if data.get(field) in (None, ""):
            return False, f"champ manquant: {field}"
    try:
        if float(data["price_usd"]) <= 0:
            return False, "price_usd doit être strictement positif"
        if data.get("volume_24h") is not None and float(data["volume_24h"]) < 0:
            return False, "volume_24h doit être positif ou nul"
    except (TypeError, ValueError):
        return False, "valeur numérique invalide"
    try:
        parse_ts(data["timestamp"], fallback_now=False)
    except ValueError as exc:
        return False, str(exc)
    return True, None


class CryptoProcessor:
    def __init__(self):
        self.consumer = None
        self.producer = None
        self.db_conn = None
        self.batch = []
        self.last_batch_time = time.monotonic()
        self.previous_prices = {}
        self.redis = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")), socket_connect_timeout=2, decode_responses=True)

    def init_kafka(self):
        delay = 2
        while True:
            try:
                self.consumer = KafkaConsumer(TOPIC_INPUT, bootstrap_servers=[KAFKA_BROKER], auto_offset_reset="earliest", enable_auto_commit=False, group_id=CONSUMER_GROUP, max_poll_records=BATCH_SIZE)
                self.producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER], acks="all", retries=5, key_serializer=lambda value: value.encode() if isinstance(value, str) else value, value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"))
                logger.info("kafka_connected | broker=%s", KAFKA_BROKER)
                return
            except NoBrokersAvailable as exc:
                logger.warning("kafka_retry | delay=%ss | %s", delay, exc)
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def init_database(self):
        delay = 2
        while True:
            try:
                self.db_conn = psycopg2.connect(connect_timeout=10, **DB_CONFIG)
                logger.info("postgres_connected | host=%s", DB_CONFIG["host"])
                return
            except psycopg2.Error as exc:
                logger.error("postgres_retry | delay=%ss | %s", delay, exc)
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def enrich_data(self, data):
        data = dict(data)
        crypto_id, price = data["crypto_id"], float(data["price_usd"])
        previous = self.previous_prices.get(crypto_id)
        if previous is None:
            try:
                cached = self.redis.get(f"last_price:{crypto_id}")
                previous = float(cached) if cached is not None else None
            except redis.RedisError as exc:
                logger.warning("redis_unavailable | %s", exc)
        volatility = abs((price - previous) / previous * 100) if previous and previous > 0 else None
        data.update({"processing_timestamp": datetime.now(timezone.utc).isoformat(), "volatility": round(volatility, 2) if volatility is not None else None, "high_volatility": volatility is not None and volatility > ALERT_THRESHOLDS["high_volatility"]})
        self.previous_prices[crypto_id] = price
        try:
            self.redis.setex(f"last_price:{crypto_id}", 86400, price)
        except redis.RedisError:
            pass
        return data

    def detect_alerts(self, data):
        alerts = []
        crypto_id, price = data["crypto_id"], float(data["price_usd"])
        candidates = [
            (crypto_id == "bitcoin" and price > ALERT_THRESHOLDS["bitcoin_price"], "price_threshold", ALERT_THRESHOLDS["bitcoin_price"], price),
            (data.get("price_change_24h") is not None and float(data.get("price_change_24h", 0)) < -ALERT_THRESHOLDS["extreme_drop"], "extreme_drop", -ALERT_THRESHOLDS["extreme_drop"], float(data.get("price_change_24h", 0))),
            (data.get("volume_24h") is not None and float(data.get("volume_24h", 0)) > ALERT_THRESHOLDS["high_volume"], "high_volume", ALERT_THRESHOLDS["high_volume"], float(data.get("volume_24h", 0))),
            (data.get("high_volatility", False), "high_volatility", ALERT_THRESHOLDS["high_volatility"], data.get("volatility")),
        ]
        for active, alert_type, threshold, current in candidates:
            if active:
                alerts.append({"crypto_id": crypto_id, "alert_type": alert_type, "threshold_value": threshold, "current_value": current, "triggered_at": data["timestamp"], "message": f"{alert_type} détectée pour {crypto_id}: {current}"})
        for alert in alerts:
            self.producer.send(TOPIC_ALERTS, key=crypto_id, value=alert)
        return alerts

    def send_to_dlq(self, original, reason, message=None):
        envelope = {"original_message": original, "error_reason": reason, "source_service": "price-processor", "failed_at": datetime.now(timezone.utc).isoformat(), "source_topic": TOPIC_INPUT, "partition": getattr(message, "partition", None), "offset": getattr(message, "offset", None), "replayable": True}
        self.producer.send(TOPIC_DLQ, value=envelope).get(timeout=10)
        DLQ_MESSAGES.inc()
        logger.warning("validation_failed | reason=%s", reason)

    def insert_batch(self):
        if not self.batch:
            return True
        prices = [(row["crypto_id"], row.get("symbol"), sanitize_numeric(row["price_usd"]), safe_int(row.get("market_cap")), safe_int(row.get("volume_24h")), sanitize_numeric(row.get("price_change_24h"), 10, 2), parse_ts(row["timestamp"]), row.get("source", "coingecko"), row.get("name")) for row in self.batch]
        alerts = [(alert["crypto_id"], alert["alert_type"], sanitize_numeric(alert["threshold_value"]), sanitize_numeric(alert["current_value"]), parse_ts(alert["triggered_at"]), alert["message"]) for row in self.batch for alert in row.get("alerts", [])]
        try:
            with self.db_conn.cursor() as cursor:
                execute_batch(cursor, """
                    INSERT INTO crypto_prices (crypto_id,symbol,price_usd,market_cap,volume_24h,price_change_24h,timestamp,source,name)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (crypto_id,timestamp) DO UPDATE SET symbol=EXCLUDED.symbol,price_usd=EXCLUDED.price_usd,market_cap=EXCLUDED.market_cap,volume_24h=EXCLUDED.volume_24h,price_change_24h=EXCLUDED.price_change_24h,source=EXCLUDED.source,name=EXCLUDED.name,ingestion_timestamp=NOW()
                """, prices)
                if alerts:
                    execute_batch(cursor, "INSERT INTO price_alerts (crypto_id,alert_type,threshold_value,current_value,triggered_at,message) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (crypto_id,alert_type,triggered_at) DO NOTHING", alerts)
            self.db_conn.commit()
            inserted = len(self.batch)
            self.batch.clear()
            self.last_batch_time = time.monotonic()
            try:
                self.consumer.commit()
            except KafkaError as exc:
                # L'upsert SQL est deja valide. Kafka rejouera au pire le batch,
                # sans doublon grace a la contrainte (crypto_id, timestamp).
                logger.warning("offset_commit_deferred | %s", exc)
            LAST_SUCCESS.set_to_current_time()
            logger.info("batch_inserted | count=%d", inserted)
            return True
        except psycopg2.Error as exc:
            ERRORS.inc()
            try:
                self.db_conn.rollback()
                self.db_conn.close()
            except psycopg2.Error:
                pass
            self.db_conn = None
            logger.error("database_write_failed | retained_batch=%d | %s", len(self.batch), exc)
            self.init_database()
            return False

    def process_message(self, message):
        with PROCESSING_TIME.time():
            CONSUMED.inc()
            try:
                data = json.loads(message.value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self.send_to_dlq(message.value.hex(), f"JSON invalide: {exc}", message)
                return
            valid, reason = validate_message(data)
            if not valid:
                self.send_to_dlq(data, reason, message)
                return
            enriched = self.enrich_data(data)
            enriched["alerts"] = self.detect_alerts(enriched)
            self.batch.append(enriched)
            if len(self.batch) >= BATCH_SIZE or time.monotonic() - self.last_batch_time >= BATCH_TIMEOUT:
                self.insert_batch()

    def run(self):
        self.init_kafka()
        self.init_database()
        logger.info("consumer_started | topic=%s | group=%s", TOPIC_INPUT, CONSUMER_GROUP)
        try:
            while True:
                records = self.consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE)
                for messages in records.values():
                    for message in messages:
                        self.process_message(message)
                if self.batch and time.monotonic() - self.last_batch_time >= BATCH_TIMEOUT:
                    self.insert_batch()
        finally:
            if self.batch:
                self.insert_batch()
            for resource in (self.consumer, self.producer, self.db_conn):
                if resource:
                    resource.close()


if __name__ == "__main__":
    start_http_server(int(os.getenv("METRICS_PORT", "8001")))
    CryptoProcessor().run()
