#!/usr/bin/env python3

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import requests
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from kafka import KafkaProducer
from kafka.errors import KafkaError

# ----------------------------
# Config
# ----------------------------
DEFAULT_KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DEFAULT_KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "crypto-prices")
DEFAULT_INTERVAL_SEC = float(os.getenv("POLL_INTERVAL_SEC", "60"))

DEFAULT_FILTER_IDS = ["monero", "aave", "solana", "okb"]

# ----------------------------
# Logging
# ----------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | producer | %(levelname)s | %(message)s",
)
logger = logging.getLogger("coingecko_kafka_collector")

MESSAGES = Counter("crypto_producer_messages_total", "Messages Kafka produits")
ERRORS = Counter("crypto_producer_errors_total", "Erreurs de collecte ou publication")
API_LATENCY = Histogram("crypto_producer_api_latency_seconds", "Latence CoinGecko")
LAST_SUCCESS = Gauge("crypto_producer_last_success_unixtime", "Dernière collecte réussie")

# ----------------------------
# Utils
# ----------------------------
def to_iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")

def parse_coingecko_ts(ts: Optional[str]) -> Optional[str]:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return to_iso_z(dt)
    except Exception:
        return ts

# ----------------------------
# HTTP session (retries)
# ----------------------------
def make_session() -> requests.Session:
    s = requests.Session()
    retries = Retry(
        total=5, connect=5, read=5,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retries)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers.update({"User-Agent": "crypto-collector/1.0"})
    return s

# ----------------------------
# Kafka producer
# ----------------------------
def make_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        linger_ms=50,
        retries=3,
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

def on_send_success(meta):
    logger.debug("Kafka ok: %s [%s] @ %s", meta.topic, meta.partition, meta.offset)

def on_send_error(excp: KafkaError):
    ERRORS.inc()
    logger.warning("Kafka send error: %s", repr(excp))

# ----------------------------
# CoinGecko
# ----------------------------
def fetch_top50_markets(session: requests.Session) -> List[Dict[str, Any]]:
    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 50,
        "page": 1,
        "price_change_percentage": "24h",
    }
    resp = session.get(url, params=params, timeout=15)
    if resp.status_code == 429:
        retry_after = resp.headers.get("Retry-After")
        sleep_s = 60
        try:
            if retry_after:
                sleep_s = max(5, int(float(retry_after)))
        except Exception:
            pass
        logger.warning("Rate limited (429). Pause %ss puis retry…", sleep_s)
        time.sleep(sleep_s)
        resp = session.get(url, params=params, timeout=15)

    if not resp.ok:
        raise RuntimeError(f"CoinGecko HTTP {resp.status_code}: {resp.text[:200]}")

    data = resp.json()
    if not isinstance(data, list):
        raise ValueError("Réponse inattendue CoinGecko (liste attendue).")
    return data

def build_messages(markets: List[Dict[str, Any]],
                   filter_ids: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    messages = []
    filt = set([i.lower() for i in (filter_ids or [])])

    for item in markets:
        cg_id = item.get("id")
        if filt and (cg_id or "").lower() not in filt:
            continue

        symbol = (item.get("symbol") or "").lower()
        name = item.get("name")
        price = item.get("current_price")
        mcap = item.get("market_cap")
        vol = item.get("total_volume")
        change24 = item.get("price_change_percentage_24h")
        last_updated = parse_coingecko_ts(item.get("last_updated"))

        msg = {
            "crypto_id": cg_id,
            "symbol": symbol,
            "name": name,
            "price_usd": price,
            "market_cap": mcap,
            "volume_24h": vol,
            "price_change_24h": change24,
            "timestamp": last_updated or to_iso_z(datetime.now(timezone.utc)),
            "source": "coingecko",
        }
        messages.append(msg)

    return messages

# ----------------------------
# Main loop
# ----------------------------
def publish_loop(bootstrap: str, topic: str, interval_sec: float,
                 filter_ids: Optional[List[str]]):
    session = make_session()
    producer = make_producer(bootstrap)

    filt_txt = ",".join(filter_ids) if filter_ids else "None (top50 complet)"
    logger.info(
        "Démarrage collecteur: kafka=%s topic=%s interval=%ss filtre=%s",
        bootstrap, topic, int(interval_sec), filt_txt
    )

    try:
        while True:
            start = time.perf_counter()
            try:
                with API_LATENCY.time():
                    markets = fetch_top50_markets(session)
                messages = build_messages(markets, filter_ids=filter_ids)

                for msg in messages:
                    key = msg["symbol"] or (msg["crypto_id"] or "unknown")
                    f = producer.send(topic, key=key, value=msg)
                    f.add_callback(on_send_success)
                    f.add_errback(on_send_error)
                producer.flush(timeout=10)
                MESSAGES.inc(len(messages))
                LAST_SUCCESS.set_to_current_time()

                logger.info("Kafka=%d messages publiés.", len(messages))

            except Exception as e:
                ERRORS.inc()
                logger.warning("Erreur cycle collecte/production: %s", e)

            elapsed = time.perf_counter() - start
            sleep_for = max(0.0, interval_sec - elapsed)
            time.sleep(sleep_for)

    except KeyboardInterrupt:
        logger.info("Arrêt demandé (CTRL+C).")
    finally:
        try:
            producer.flush(timeout=5)
        except Exception:
            pass
        producer.close()
        session.close()
        logger.info("Fermeture propre.")

def parse_args():
    p = argparse.ArgumentParser(description="CoinGecko (top 50) -> Kafka")
    p.add_argument("--bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP,
                   help="Bootstrap Kafka (ex: localhost:9092 ou kafka:29092)")
    p.add_argument("--topic", default=DEFAULT_KAFKA_TOPIC,
                   help="Topic Kafka (ex: crypto-prices)")
    p.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_SEC,
                   help="Intervalle en secondes (défaut 60)")
    p.add_argument("--ids", default=os.getenv("FILTER_IDS", ",".join(DEFAULT_FILTER_IDS)),
                   help="IDs CoinGecko à conserver (csv). Vide pour top50 complet.")
    return p.parse_args()

def normalize_ids(ids_csv: str) -> List[str]:
    ids_csv = (ids_csv or "").strip()
    if not ids_csv:
        return []
    return [x.strip().lower() for x in ids_csv.split(",") if x.strip()]

if __name__ == "__main__":
    args = parse_args()
    start_http_server(int(os.getenv("METRICS_PORT", "8000")))

    filter_ids = normalize_ids(args.ids)
    if args.interval < 10:
        logger.warning("Intervalle trop court (%.1fs). Passage à 60s.", args.interval)
        args.interval = 60.0

    publish_loop(args.bootstrap, args.topic, args.interval, filter_ids if filter_ids else None)
