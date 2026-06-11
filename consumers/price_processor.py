#!/usr/bin/env python3
"""
Consommateur Kafka pour le traitement des données crypto
Fonctionnalités :
- Validation des messages
- Enrichissement (volatilité, high_volatility flag)
- Détection d'alertes
- Insertion batch en base de données (idempotence)
- Gestion du Dead Letter Queue
- Nettoyage des valeurs numériques pour respecter les types DECIMAL/BIGINT du TD
"""

import json
import logging
import os
import time

import psycopg2
from psycopg2.extras import execute_batch
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from decimal import Decimal, ROUND_DOWN, InvalidOperation

# Configuration logging
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format='%(asctime)s - [%(levelname)s] - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration Kafka
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_INPUT = os.getenv("TOPIC_IN", "crypto-prices")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", "crypto-alerts")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "dead-letter-queue")
CONSUMER_GROUP = os.getenv("GROUP_ID", "crypto-consumer-group")

# Configuration PostgreSQL
DB_CONFIG = {
    "host": os.getenv("PG_HOST", "postgres"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "cryptowatch_db"),
    "user": os.getenv("PG_USER", "airflow"),
    "password": os.getenv("PG_PASSWORD", "airflow"),
}

# Configuration du traitement par batch
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
BATCH_TIMEOUT = int(os.getenv("BATCH_INTERVAL_SEC", "10"))

# Seuils d'alertes
ALERT_THRESHOLDS = {
    "bitcoin_price": 50000,  # USD
    "high_volatility": 10,   # %
    "extreme_drop": 15,      # %
    "high_volume": 50_000_000_000  # USD
}

# -------------------
# Fonctions utilitaires
# -------------------
def sanitize_numeric(value, max_digits=18, decimal_places=8):
    """
    Convertit une valeur en Decimal arrondi pour respecter DECIMAL/NUMERIC du TD.
    Tronque (ROUND_DOWN) et borne si trop grand.
    """
    try:
        d = Decimal(str(value))
        q = Decimal(f"1.{'0'*decimal_places}")
        d = d.quantize(q, rounding=ROUND_DOWN)
        # contrôle du nombre de chiffres avant la virgule
        if d.as_tuple().exponent < 0:
            int_digits = len(d.as_tuple().digits) + d.as_tuple().exponent
        else:
            int_digits = len(d.as_tuple().digits)
        if int_digits > (max_digits - decimal_places):
            return Decimal(0)
        return d
    except Exception:
        return Decimal(0)

def safe_int(value):
    """Convertit proprement en BIGINT en tronquant vers 0 et en bornant la plage signée."""
    try:
        d = Decimal(str(value)).to_integral_value(rounding=ROUND_DOWN)
        if d > Decimal(9223372036854775807):
            return 9223372036854775807
        if d < Decimal(-9223372036854775808):
            return -9223372036854775808
        return int(d)
    except (InvalidOperation, TypeError, ValueError):
        return 0

def parse_ts(ts: str) -> datetime:
    """ISO8601 (avec/ sans Z) -> datetime aware (UTC)."""
    if not ts:
        return datetime.now(timezone.utc)
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return datetime.now(timezone.utc)

class CryptoProcessor:
    def __init__(self):
        self.consumer = None
        self.producer = None
        self.db_conn = None
        self.batch = []
        self.last_batch_time = time.time()
        self.previous_prices = {}  # Pour calculer la volatilité

    # -------------------
    # Kafka
    # -------------------
    def init_kafka_consumer(self):
        """Initialise le consumer Kafka avec retry"""
        while True:
            try:
                self.consumer = KafkaConsumer(
                    TOPIC_INPUT,
                    bootstrap_servers=[KAFKA_BROKER],
                    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                    auto_offset_reset='earliest',
                    enable_auto_commit=False,          # on committra après flush DB
                    group_id=CONSUMER_GROUP,
                    max_poll_records=BATCH_SIZE
                )
                logger.info("✅ Kafka Consumer connecté")
                return
            except NoBrokersAvailable:
                logger.warning("⏳ Kafka non disponible, retry dans 5s...")
                time.sleep(5)

    def init_kafka_producer(self):
        """Initialise le producer Kafka pour les alertes et la DLQ"""
        while True:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=[KAFKA_BROKER],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8')
                )
                logger.info("✅ Kafka Producer connecté")
                return
            except NoBrokersAvailable:
                logger.warning("⏳ Producer Kafka non disponible, retry dans 5s...")
                time.sleep(5)

    # -------------------
    # PostgreSQL
    # -------------------
    def init_database(self):
        """Connexion PostgreSQL avec retry"""
        while True:
            try:
                self.db_conn = psycopg2.connect(**DB_CONFIG)
                logger.info("✅ Connexion PostgreSQL réussie")
                self.create_tables()
                return
            except Exception as e:
                logger.error(f"❌ Erreur connexion PostgreSQL : {e}")
                time.sleep(5)

    def create_tables(self):
        """Vérifie que les tables existent (créées par init.sql)"""
        try:
            with self.db_conn.cursor() as cur:
                cur.execute("""
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables
                        WHERE table_name = 'crypto_prices'
                    );
                """)
                exists = cur.fetchone()[0]
                if exists:
                    logger.info("🗄️  Tables vérifiées (créées par init.sql)")
                else:
                    logger.error("❌ Table crypto_prices n'existe pas - init.sql non exécuté ?")
        except Exception as e:
            logger.error(f"❌ Erreur lors de la vérification des tables : {e}")

    # -------------------
    # Validation / Enrichissement
    # -------------------
    def validate_message(self, data):
        required_fields = ["crypto_id", "price_usd", "timestamp"]
        if not isinstance(data, dict):
            return False, "Structure JSON invalide"
        for field in required_fields:
            if field not in data:
                return False, f"Champ manquant: {field}"
        try:
            price = float(data["price_usd"])
            if price <= 0:
                return False, f"Prix invalide: {price}"
        except (ValueError, TypeError):
            return False, f"Prix non numérique: {data['price_usd']}"
        # timestamp parseable ?
        _ = parse_ts(data.get("timestamp"))
        return True, None

    def enrich_data(self, data):
        crypto_id = data["crypto_id"]
        current_price = float(data["price_usd"])
        data["processing_timestamp"] = datetime.now(timezone.utc).isoformat()

        prev = self.previous_prices.get(crypto_id)
        if prev is not None and prev > 0:
            volatility = abs((current_price - prev) / prev * 100)
            data["volatility"] = round(volatility, 2)
            data["high_volatility"] = volatility > ALERT_THRESHOLDS["high_volatility"]
        else:
            data["volatility"] = None
            data["high_volatility"] = False

        self.previous_prices[crypto_id] = current_price
        return data

    def detect_alerts(self, data):
        alerts = []
        crypto_id = data["crypto_id"]
        price = float(data["price_usd"])

        if crypto_id == "bitcoin" and price > ALERT_THRESHOLDS["bitcoin_price"]:
            alerts.append({
                "crypto_id": crypto_id,
                "alert_type": "price_threshold",
                "threshold_value": ALERT_THRESHOLDS["bitcoin_price"],
                "current_value": price,
                "message": f"🚨 Bitcoin a franchi {ALERT_THRESHOLDS['bitcoin_price']} USD (prix actuel: {price} USD)",
                "triggered_at": datetime.now(timezone.utc).isoformat()
            })

        price_change_24h = data.get("price_change_24h")
        if price_change_24h is not None:
            try:
                if float(price_change_24h) < -ALERT_THRESHOLDS["extreme_drop"]:
                    alerts.append({
                        "crypto_id": crypto_id,
                        "alert_type": "extreme_drop",
                        "threshold_value": -ALERT_THRESHOLDS["extreme_drop"],
                        "current_value": float(price_change_24h),
                        "message": f"⚠️ {crypto_id} a perdu {abs(float(price_change_24h)):.2f}% en 24h",
                        "triggered_at": datetime.now(timezone.utc).isoformat()
                    })
            except Exception:
                pass

        volume_24h = data.get("volume_24h")
        if volume_24h is not None:
            try:
                if float(volume_24h) > ALERT_THRESHOLDS["high_volume"]:
                    alerts.append({
                        "crypto_id": crypto_id,
                        "alert_type": "high_volume",
                        "threshold_value": ALERT_THRESHOLDS["high_volume"],
                        "current_value": float(volume_24h),
                        "message": f"📊 Volume exceptionnellement élevé pour {crypto_id} : {float(volume_24h):,.0f} USD",
                        "triggered_at": datetime.now(timezone.utc).isoformat()
                    })
            except Exception:
                pass

        if data.get("high_volatility"):
            alerts.append({
                "crypto_id": crypto_id,
                "alert_type": "high_volatility",
                "threshold_value": ALERT_THRESHOLDS["high_volatility"],
                "current_value": data.get("volatility"),
                "message": f"🔥 Forte volatilité détectée pour {crypto_id} : {data.get('volatility'):.2f}%",
                "triggered_at": datetime.now(timezone.utc).isoformat()
            })

        for alert in alerts:
            try:
                self.producer.send(TOPIC_ALERTS, alert)
            except Exception as e:
                logger.warning(f"Échec envoi alerte: {e}")

        if alerts:
            logger.info(f"🚨 {len(alerts)} alerte(s) émise(s) pour {crypto_id}")

        return alerts

    def send_to_dlq(self, message, error):
        dlq_message = {
            "original_message": message,
            "error": error,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "topic": TOPIC_INPUT
        }
        try:
            self.producer.send(TOPIC_DLQ, dlq_message)
            logger.warning(f"⚠️ Message envoyé au DLQ : {error}")
        except Exception as e:
            logger.error(f"Échec envoi DLQ: {e}")

    # -------------------
    # Batch & insertion
    # -------------------
    def insert_batch(self):
        if not self.batch:
            return
        try:
            with self.db_conn.cursor() as cur:
                insert_query = """
                    INSERT INTO crypto_prices
                      (crypto_id, symbol, price_usd, market_cap, volume_24h,
                       price_change_24h, "timestamp", source)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (crypto_id, "timestamp") DO UPDATE
                    SET symbol = EXCLUDED.symbol,
                        price_usd = EXCLUDED.price_usd,
                        market_cap = EXCLUDED.market_cap,
                        volume_24h = EXCLUDED.volume_24h,
                        price_change_24h = EXCLUDED.price_change_24h,
                        source = EXCLUDED.source
                """
                batch_data = []
                for item in self.batch:
                    batch_data.append((
                        item.get("crypto_id"),
                        item.get("symbol"),
                        sanitize_numeric(item.get("price_usd")),                         # NUMERIC(18,8)
                        safe_int(item.get("market_cap")),                                # BIGINT
                        safe_int(item.get("volume_24h")),                               # BIGINT
                        sanitize_numeric(item.get("price_change_24h"), 10, 2),          # NUMERIC(10,2)
                        parse_ts(item.get("timestamp")),                                # -> datetime
                        item.get("source", "coingecko")
                    ))
                execute_batch(cur, insert_query, batch_data)

                alerts_to_insert = []
                for item in self.batch:
                    for alert in (item.get("alerts") or []):
                        alerts_to_insert.append((
                            alert.get("crypto_id"),
                            alert.get("alert_type"),
                            sanitize_numeric(alert.get("threshold_value")),
                            sanitize_numeric(alert.get("current_value")),
                            parse_ts(alert.get("triggered_at")),
                            alert.get("message")
                        ))
                if alerts_to_insert:
                    alert_query = """
                        INSERT INTO price_alerts
                          (crypto_id, alert_type, threshold_value, current_value,
                           triggered_at, message)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """
                    execute_batch(cur, alert_query, alerts_to_insert)

                self.db_conn.commit()
                logger.info(f"💾 Batch de {len(self.batch)} messages insérés en base")

            self.batch = []
            self.last_batch_time = time.time()

            # ✅ Commit Kafka après succès DB (at-least-once cohérent)
            try:
                self.consumer.commit()
            except Exception as e:
                logger.warning(f"Commit offset Kafka a échoué (non bloquant): {e}")

        except Exception as e:
            logger.error(f"❌ Erreur lors de l'insertion batch : {e}")
            try:
                self.db_conn.rollback()
            except Exception:
                pass
            # éviter de rejouer indéfiniment si erreur systémique
            self.batch = []
            self.last_batch_time = time.time()

    def should_flush_batch(self):
        return (len(self.batch) >= BATCH_SIZE) or ((time.time() - self.last_batch_time) >= BATCH_TIMEOUT)

    # -------------------
    # Traitement message
    # -------------------
    def process_message(self, message):
        data = message.value
        is_valid, error = self.validate_message(data)
        if not is_valid:
            self.send_to_dlq(data, error)
            return
        data = self.enrich_data(data)
        alerts = self.detect_alerts(data)
        data["alerts"] = alerts
        self.batch.append(data)
        if self.should_flush_batch():
            self.insert_batch()

    # -------------------
    # Main
    # -------------------
    def run(self):
        self.init_kafka_consumer()
        self.init_kafka_producer()
        self.init_database()

        logger.info("🚀 Price Processor démarré, en attente de messages...")

        try:
            for message in self.consumer:
                self.process_message(message)
                # (on commit désormais après flush DB dans insert_batch)
        except KeyboardInterrupt:
            logger.info("⏹️  Arrêt demandé par l'utilisateur")
        except Exception as e:
            logger.error(f"❌ Erreur fatale : {e}")
        finally:
            if self.batch:
                self.insert_batch()
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            if self.db_conn:
                self.db_conn.close()
            logger.info("👋 Price Processor arrêté proprement")


if __name__ == "__main__":
    processor = CryptoProcessor()
    processor.run()
