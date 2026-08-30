#!/bin/bash

set -e

BROKER="kafka:29092"

echo "Création des topics Kafka sur le broker ${BROKER}..."

create_topic() {
  local topic=$1
  local partitions=$2
  local replication=$3

  echo "Création du topic '${topic}' (${partitions} partitions, réplication ${replication})"
  kafka-topics --create \
    --if-not-exists \
    --topic "$topic" \
    --bootstrap-server "$BROKER" \
    --partitions "$partitions" \
    --replication-factor "$replication"
}

create_topic "crypto-prices" 3 1
create_topic "crypto-processed" 2 1
create_topic "crypto-alerts" 1 1
create_topic "dead-letter-queue" 1 1

# Rétention explicite : 7 jours pour les flux, 30 jours pour permettre
# l'investigation et le rejeu contrôlé de la DLQ.
kafka-configs --bootstrap-server "$BROKER" --entity-type topics --entity-name crypto-prices \
  --alter --add-config retention.ms=604800000
kafka-configs --bootstrap-server "$BROKER" --entity-type topics --entity-name crypto-processed \
  --alter --add-config retention.ms=604800000
kafka-configs --bootstrap-server "$BROKER" --entity-type topics --entity-name crypto-alerts \
  --alter --add-config retention.ms=604800000
kafka-configs --bootstrap-server "$BROKER" --entity-type topics --entity-name dead-letter-queue \
  --alter --add-config retention.ms=2592000000

echo "Tous les topics ont été créés avec succès !"

echo "Liste des topics existants :"
kafka-topics --list --bootstrap-server "$BROKER"
