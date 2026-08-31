# Crypto Data Platform

Plateforme data conteneurisée qui collecte les marchés CoinGecko, transporte les événements dans Kafka, valide et stocke les prix dans PostgreSQL, puis calcule des statistiques quotidiennes avec Spark sous le contrôle d’Airflow. Prometheus et Grafana assurent la supervision.

## Architecture

```text
CoinGecko → Producer Python → Kafka → Consumer Python → PostgreSQL
                                  ├→ alertes / DLQ       ↑
                                  └──────────────────────┤
Airflow → Spark master/worker ───────────────────────────┘

Applications + exporters → Prometheus → Grafana / alertes
```

Technologies : Python 3.11, Kafka 7.6, PostgreSQL 15, Redis 7, Airflow 2.9, Spark 3.5, Prometheus, Grafana, Docker Compose et GitHub Actions.

## Démarrage rapide

Prérequis : Docker Desktop avec Compose v2, Git, environ 8 Go de RAM disponibles.

```powershell
Copy-Item .env.example .env
# Remplacer les mots de passe et AIRFLOW_FERNET_KEY dans .env
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

| Interface | URL |
|---|---|
| Airflow | <http://localhost:8080> |
| Spark | <http://localhost:8082> |
| Prometheus | <http://localhost:9090> |
| Grafana | <http://localhost:3000> |

Le producer collecte le top 50 si `FILTER_IDS` est vide. Par défaut, `.env.example` limite la démonstration à quatre actifs. Les mots de passe fournis sont uniquement des valeurs locales à remplacer.

## Pipelines

- Temps réel : messages JSON dans `crypto-prices` (3 partitions), clé Kafka par symbole, validation, cache Redis, upsert SQL et commit d’offset après succès.
- Erreurs : messages non conformes dans `dead-letter-queue` avec motif, source, partition, offset et contenu rejouable.
- Métier : alertes de prix, baisse, volume et volatilité dans `crypto-alerts` et `price_alerts`.
- Quotidien : DAG `crypto_daily_spark_pipeline`, agrégations Spark, staging/upsert de `daily_crypto_stats`, puis contrôle qualité.

## Monitoring

Prometheus collecte le producer, le consumer, Kafka, PostgreSQL et les conteneurs toutes les 15 secondes. Le dashboard **Crypto Data Platform** est provisionné au premier démarrage. Les alertes couvrent : données absentes, lag consumer, Kafka/PostgreSQL indisponibles et arrivée en DLQ.

## Tests et CI

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
ruff check producers consumers spark/jobs tests
pytest -m "not integration"
```

GitHub Actions lance compilation, lint, couverture, tests unitaires/intégration/qualité, validation Compose et build des images sur les pushes et pull requests. Après succès sur `main` ou un tag `v*`, les images producer/consumer sont publiées dans GHCR avec les tags SHA, `latest` et version. Un lancement manuel approuvé sur l’environnement `production` déploie par SSH puis exécute les healthchecks. La stratégie recommandée est `main`, `develop`, `feature/*`, `fix/*`, avec revue avant fusion.

Pour un déploiement Linux direct avec les images publiées :

```bash
GHCR_OWNER=vincentcarradot IMAGE_TAG=v1.0.0 bash ./scripts/deploy.sh
```

La publication GHCR et la release nécessitent un push GitHub ; elles ne sont pas simulées localement.

## Arborescence

```text
airflow/dags/       DAGs et orchestration
consumers/          validation, enrichissement, DB, alertes, DLQ
producers/          collecte CoinGecko et publication Kafka
spark/jobs/         agrégation distribuée quotidienne
sql/                schéma PostgreSQL idempotent
monitoring/         Prometheus, règles et dashboard Grafana
tests/              tests unitaires et intégration optionnelle
docs/               livrables du Bloc 4 et runbooks
.github/workflows/  pipeline CI
```

## Exploitation

```bash
docker compose logs -f crypto-producer price-processor
docker compose exec postgres psql -U airflow -d cryptowatch_db
docker compose down
```

`docker compose down -v` efface les données et ne doit être utilisé qu’après sauvegarde. La procédure complète, les ports, la restauration et le dépannage sont dans [la documentation technique](docs/06_documentation_technique.md).

## Documentation Bloc 4

1. [Rapport d’analyse](docs/01_rapport_analyse.md)
2. [Composants](docs/02_composants_architecture.md)
3. [Schéma de données](docs/03_schema_donnees.md)
4. [Pipelines et DLQ](docs/04_pipelines.md)
5. [Feuille de route d’exploitation](docs/05_feuille_route_exploitation.md)
6. [Documentation technique](docs/06_documentation_technique.md)
7. [Cahier de recette](docs/07_cahier_recette_tests.md)
8. [Gestion de l’incident Kafka](docs/08_gestion_incident.md)

## Sécurité

`.env` est ignoré par Git. Ne jamais publier mots de passe, clés Fernet, exports de base ou journaux. Pour un environnement partagé, ajouter TLS, SASL Kafka, un gestionnaire de secrets et des comptes PostgreSQL séparés à privilèges minimaux.
