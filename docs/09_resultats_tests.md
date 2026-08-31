# Résultats de validation

## Environnement

- Date : 31 août 2026.
- Branche et commit de départ : `main`, `78e8419` ; campagne exécutée avec les modifications locales de la checklist.
- Docker Desktop : 4.56.0 ; Docker Engine : 29.1.3.
- PostgreSQL 15, Kafka/Confluent 7.6.0, Airflow 2.9.3, Spark 3.5.1.
- Python local : 3.13.14 ; Python CI ciblé : 3.11.

## Résumé

- Scénarios fonctionnels exécutés : 10.
- Scénarios OK après correction : 10.
- Tests automatisés : 22 réussis (13 unitaires, 9 intégration/qualité).
- Couverture observée : 42 %.
- Ruff, compilation Python et `docker compose config --quiet` : succès.
- Données synthétiques nettoyées après mesure : 2 000 lignes `performance-test` et 1 ligne `resilience-test` supprimées ; aucune donnée métier supprimée.

## T01 — CoinGecko

Requête réelle vers `/api/v3/coins/markets` : HTTP 200, 3 212 octets en 0,634578 seconde. Les logs du producer confirment deux cycles successifs de 4 messages publiés dans Kafka.

## T02 — Producer vers Kafka

`kafka-console-consumer` a lu un message du topic `crypto-prices` contenant `crypto_id=solana`, symbole, prix, capitalisation, volume, variation, timestamp ISO-8601 et source `coingecko`.

## T03 — Kafka, consumer et PostgreSQL

La requête sur les cinq dernières ingestions a retourné AAVE, Solana, Monero et OKB avec prix, volume, timestamp source et `ingestion_timestamp`. L’upsert empêche les doublons grâce à l’index unique `(crypto_id, timestamp)`.

## T04 — Validation et DLQ

Un message `checklist-invalid-20260831` avec `price_usd=null` a été injecté. Résultat : 0 ligne correspondante dans `crypto_prices`. La DLQ contient le payload original, `error_reason=champ manquant: price_usd`, le service source, l’heure d’échec, le topic, la partition 0, l’offset 412 et `replayable=true`.

## T05 — Spark

`daily_crypto_stats` contient pour le 30 août 2026 quatre cryptos et 364 observations. Les colonnes `avg_price`, `min_price`, `max_price`, `avg_volume`, `volatility` et `observation_count` sont renseignées. Exemples : AAVE 91 observations, Monero 91, OKB 91, Solana 91.

## T06 — Airflow

Le run `fix_validation_spark_20260830` est en succès : `check_postgresql`, `compute_daily_statistics` et `data_quality_check` sont en succès. Le run `fix_validation_analysis_20260830` est également en succès avec ses cinq tâches. Le scheduler a été stabilisé par un healthcheck à 30 secondes et les DAGs sont intégrés dans l’image Airflow plutôt que lus depuis un montage Windows instable.

## T07 — Kafka indisponible

Kafka a été arrêté volontairement. Après la durée `for: 1m`, Prometheus retournait deux séries `KafkaUnavailable` en `firing` : exporter indisponible et broker absent. Après redémarrage de Kafka et de l’exporter, la requête `ALERTS{alertname="KafkaUnavailable",alertstate="firing"}` a retourné un vecteur vide.

La règle a été renforcée pour évaluer `up == 0`, `kafka_brokers < 1` et l’absence de `kafka_brokers`.

## T08 — Fraîcheur

Le producer a été arrêté. La règle conserve la dernière valeur sur 10 minutes, devient vraie au-delà de 300 secondes puis attend `for: 2m`. `CryptoDataStale` est passé en `firing` avec `activeAt=2026-08-31T08:00:15Z`. Après redémarrage et nouvelle collecte, le vecteur d’alerte est redevenu vide.

## T09 — Résilience PostgreSQL

PostgreSQL a été arrêté puis un message `postgres-recovery-20260831` a été publié. Le consumer a journalisé `database_write_failed | retained_batch=1`, puis des retries à 2, 4, 8 et 16 secondes. À 08:08:09 UTC, `postgres_connected` a été suivi de `batch_inserted | count=1`. La ligne de prix à 123,45 USD était ensuite lisible en base.

Le consumer reconnecte désormais explicitement PostgreSQL en conservant le batch. Un échec de commit Kafka après un upsert SQL est journalisé et ne fait plus planter le processus ; un éventuel rejeu reste idempotent.

## T10 — Performance

Le premier essai a exposé un défaut réel : 951/1 000 messages étaient écrits, le dernier batch de 49 attendant un nouveau message. La boucle a été corrigée avec `consumer.poll()` et un flush temporel en période silencieuse. Après redémarrage, les 49 offsets non commités ont été rejoués et le total a atteint 1 000.

Deuxième essai, retenu comme résultat final :

| Mesure | Valeur observée |
|---|---:|
| Messages envoyés / stockés / erreurs | 1 000 / 1 000 / 0 |
| Publication Kafka | 0,494 s, 2 025,44 msg/s |
| Bout-en-bout PostgreSQL | 2,642 s, 378,43 msg/s |
| CPU consumer / mémoire | 0,56 % / 31,84 MiB |
| CPU Kafka / mémoire | 2,82 % / 414,2 MiB |
| CPU PostgreSQL / mémoire | 0,96 % / 59,66 MiB |

Le script reproductible est `tests/performance/benchmark_pipeline.py`.

## CI/CD et limites externes

Le workflow localement validé effectue CI, build, publication GHCR avec tags SHA/`latest`/`v*`, puis déploiement SSH manuel sur l’environnement protégé `production` et healthchecks. Les scripts de déploiement et rollback sont présents.

Les éléments suivants restent volontairement non déclarés comme exécutés : push du workflow, pipeline GitHub vert/rouge, packages GHCR, déploiement distant et release `v1.0.0`. Ils exigent l’autorisation d’écrire sur le dépôt distant, les secrets SSH et la validation de l’environnement GitHub. Après configuration, exécuter un push sur `main`, créer le tag `v1.0.0`, lancer manuellement le déploiement puis réaliser les captures listées dans `docs/evidences/README.md`.
