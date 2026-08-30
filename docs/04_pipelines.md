# Pipelines et contrats

## Temps réel

```text
CoinGecko --JSON--> producer --crypto-prices--> consumer --upsert--> PostgreSQL
                                             ├--crypto-alerts--> alertes métier
                                             └--dead-letter-queue--> investigation/rejeu
```

Le producer interroge 50 marchés, filtre éventuellement `FILTER_IDS`, normalise le timestamp UTC et publie avec `acks=all`. Le contrat minimal exige `crypto_id`, `price_usd > 0` et un timestamp ISO-8601 ; `volume_24h`, s’il existe, doit être positif. La livraison est *at-least-once* : commit Kafka seulement après commit SQL.

Une entrée DLQ contient le message original, `error_reason`, service et topic sources, partition, offset, date d’échec et indicateur `replayable`. Après correction : inspecter avec `python consumers/replay_dlq.py`, corriger si nécessaire, puis utiliser `--execute` pour republier dans `crypto-prices`. Vérifier l’upsert et archiver l’incident. Ne jamais republier automatiquement sans validation, au risque d’une boucle.

## Batch orchestré

```text
check_postgresql → Spark daily_crypto_stats → data_quality_check
```

Le DAG `crypto_daily_spark_pipeline` s’exécute à 01:15 UTC. Spark lit uniquement la journée logique, filtre les prix invalides, agrège par actif, écrit en staging puis réalise un upsert. Le contrôle final exige au moins une statistique et une observation par groupe. Trois retries espacés de deux minutes couvrent les incidents transitoires.

## Supervision

Les applications exposent `/metrics`; Kafka et PostgreSQL utilisent des exporters, cAdvisor mesure les conteneurs. Prometheus collecte toutes les 15 secondes et Grafana lit Prometheus. Les règles couvrent fraîcheur, lag, Kafka, PostgreSQL et DLQ.
