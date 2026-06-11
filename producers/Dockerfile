FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates locales tzdata \
 && rm -rf /var/lib/apt/lists/*

RUN sed -i 's/# fr_FR.UTF-8 UTF-8/fr_FR.UTF-8 UTF-8/' /etc/locale.gen && locale-gen
ENV LANG=fr_FR.UTF-8 LC_ALL=fr_FR.UTF-8 TZ=Europe/Paris

WORKDIR /app

COPY producers/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY producers/crypto_collector.py /app/producers/crypto_collector.py
COPY producers/entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

ENV KAFKA_BOOTSTRAP=kafka:29092 \
    KAFKA_TOPIC=crypto-prices \
    POLL_INTERVAL_SEC=60 \
    FILTER_IDS=monero,aave,solana,okb

ENTRYPOINT ["/app/entrypoint.sh"]
