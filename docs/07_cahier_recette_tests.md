# Cahier de recette et stratégie de tests

Les tests unitaires tournent avec `pytest -m "not integration"`. Le test d’intégration PostgreSQL nécessite `RUN_INTEGRATION_TESTS=1` et `TEST_DATABASE_URL`. La CI exécute compilation, lint, tests, validation Compose et builds Docker.

| ID | Fonction | Procédure | Résultat attendu | Résultat réel | Statut |
|---|---|---|---|---|---|
| T01 | API | lancer producer et consulter logs | HTTP 200, messages > 0 | à renseigner | à tester |
| T02 | Kafka | consommer `crypto-prices` | JSON conforme reçu | à renseigner | à tester |
| T03 | Consumer | requêter `crypto_prices` | ligne insérée sans doublon | à renseigner | à tester |
| T04 | Validation | publier prix négatif/JSON cassé | enveloppe dans DLQ | couvert unitairement | réussi si CI verte |
| T05 | Spark | déclencher DAG quotidien | upserts dans `daily_crypto_stats` | à renseigner | à tester |
| T06 | Airflow | afficher le graphe du DAG | 3 tâches `success` | à renseigner | à tester |
| T07 | Monitoring | arrêter Kafka > 1 min | alerte `KafkaUnavailable` | à renseigner | à tester |
| T08 | Fraîcheur | arrêter producer > 7 min | `CryptoDataStale` active | à renseigner | à tester |
| T09 | Résilience DB | arrêter/reprendre PostgreSQL | offset non perdu, batch inséré | à renseigner | à tester |
| T10 | Performance | relever débit/latence/CPU/RAM 15 min | aucune erreur, lag stable | à renseigner | à tester |

## Qualité des données

Les assertions sont : `crypto_id IS NOT NULL`, `price_usd > 0`, `volume_24h >= 0`, timestamp valide, unicité `(crypto_id,timestamp)`, `observation_count > 0`. Conserver pour la soutenance les sorties CI, captures Airflow/Grafana et résultats SQL datés ; ce document ne prétend pas qu’un essai manuel non exécuté a réussi.
