#!/usr/bin/env bash
set -e

echo "Démarrage du producteur CoinGecko..."

exec python /app/producers/crypto_collector.py
