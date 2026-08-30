# Schéma de données

```text
crypto_prices (crypto_id, timestamp) 1 ─── n daily_crypto_stats (crypto_id, date)
                    │
                    └────────────────────── n price_alerts (crypto_id, triggered_at)

pipeline_monitoring : journal indépendant des exécutions Airflow
```

Les relations sont logiques car `crypto_id` vient d’un référentiel externe non stocké localement ; aucune clé étrangère ne bloquera l’ingestion lors de l’arrivée d’un nouvel actif.

## `crypto_prices`

| Colonne | Type | Contrainte / usage |
|---|---|---|
| id | SERIAL | clé primaire technique |
| crypto_id | VARCHAR(50) | identifiant CoinGecko, non nul dans le contrat |
| symbol, name, source | VARCHAR | métadonnées |
| price_usd | NUMERIC(18,8) | prix strictement positif validé en amont |
| market_cap, volume_24h | BIGINT | métriques de marché |
| price_change_24h | NUMERIC(10,2) | variation en pourcentage |
| timestamp | TIMESTAMPTZ | temps événement, UTC |
| ingestion_timestamp | TIMESTAMPTZ | temps d’arrivée, défaut `NOW()` |

La contrainte unique `(crypto_id, timestamp)` rend les relectures Kafka idempotentes. Les index `(symbol,timestamp)` et `timestamp` servent les recherches et fenêtres quotidiennes.

## `daily_crypto_stats`

Clé primaire `(date, crypto_id)`. Les colonnes sont `avg_price`, `min_price`, `max_price`, `median_price`, `avg_volume`, `avg_change_24h`, `volatility`, `observation_count` et `created_at`. La clé composée garantit un seul résultat par jour et actif ; l’upsert autorise un recalcul.

## `price_alerts`

`id` est la clé primaire. `crypto_id`, `alert_type`, `threshold_value`, `current_value`, `triggered_at` et `message` conservent la décision métier. L’index `(crypto_id, triggered_at)` accélère l’historique d’un actif ; l’unicité `(crypto_id, alert_type, triggered_at)` rend aussi les alertes idempotentes lors d’un rejeu Kafka.

## `pipeline_monitoring`

`id` est la clé primaire ; `dag_id`, `task_id`, `execution_date`, `status`, `duration`, `error_message`, `created_at` décrivent une exécution. Les index par DAG/exécution et statut servent les diagnostics.

Le DDL exécutable et idempotent est dans [`sql/init.sql`](../sql/init.sql).
