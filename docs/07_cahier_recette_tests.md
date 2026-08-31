# Cahier de recette et résultats

Campagne exécutée le 31 août 2026 sur la stack Docker locale. Les détails, commandes, mesures et limites sont consignés dans `docs/09_resultats_tests.md`.

| ID | Fonction | Résultat attendu | Résultat réel observé | Statut | Preuve textuelle |
|---|---|---|---|---|---|
| T01 | API CoinGecko | HTTP 200, JSON valide | HTTP 200, 3 212 octets, 0,635 s ; producer : 4 messages publiés | ✅ OK | réponse HTTP et logs producer |
| T02 | Producer → Kafka | JSON conforme reçu | message Solana complet reçu depuis `crypto-prices` | ✅ OK | Kafka console consumer |
| T03 | Consumer → PostgreSQL | insertion sans doublon | dernières lignes AAVE/SOL/XMR/OKB présentes avec horodatage d’ingestion | ✅ OK | requête `crypto_prices` |
| T04 | Message invalide | rejet et enveloppe DLQ | 0 ligne stockée ; DLQ avec motif, payload, horodatage, partition et offset | ✅ OK | marqueur `checklist-invalid-20260831` |
| T05 | Spark | statistiques générées | 4 cryptos, 364 observations, agrégats prix/volume/volatilité | ✅ OK | requête `daily_crypto_stats` |
| T06 | Airflow | tâches en succès | DAG Spark : 3/3 succès ; DAG analyse : 5/5 succès | ✅ OK | métadonnées Airflow |
| T07 | Kafka indisponible | alerte puis résolution | `KafkaUnavailable` firing après 1 min, inactive après reprise | ✅ OK | API Prometheus `ALERTS` |
| T08 | Données obsolètes | alerte après 7 min | `CryptoDataStale` firing après 5 min + `for: 2m`, inactive après reprise | ✅ OK | API Prometheus/règles |
| T09 | PostgreSQL indisponible | retry, batch conservé, reprise | batch=1 retenu, retries 2/4/8/16 s, reconnexion et insertion | ✅ OK | logs et marqueur `postgres-recovery-20260831` |
| T10 | Performance | charge stable et mesurée | 1 000/1 000, 0 erreur, 2 025,44 msg/s publication, 378,43 msg/s bout-en-bout | ✅ OK | benchmark reproductible |

## Tests automatisés

- Ruff : succès.
- Tests unitaires : 13 réussis.
- Tests intégration et qualité : 9 réussis.
- Couverture réelle : 42 % sur `producers` et `consumers`.
- Règles qualité validées : identifiant non nul, prix positif, timestamp non nul, volume non négatif et absence de doublon `(crypto_id, timestamp)`.

## Preuves visuelles restant à produire

Les captures Airflow, Grafana, Prometheus, GitHub Actions et GHCR ne peuvent pas être fabriquées par un test terminal. La nomenclature attendue est documentée dans `docs/evidences/README.md`. Les captures GitHub ne seront possibles qu’après commit/push et exécution réelle du workflow.
