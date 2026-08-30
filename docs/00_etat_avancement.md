# État d’avancement du plan Bloc 4

## Implémenté et versionné

- traitement PySpark quotidien et table de staging ;
- DAG Airflow `crypto_daily_spark_pipeline` avec check DB, Spark et qualité ;
- CI GitHub Actions : lint, unitaires, intégration PostgreSQL, Compose et builds ;
- Prometheus, exporters Kafka/PostgreSQL, métriques applicatives et cAdvisor ;
- dashboard Grafana provisionné et cinq alertes techniques ;
- healthchecks des services critiques ;
- validation stricte, retries, logs structurés, offset après commit et DLQ rejouable ;
- rôle Redis explicite : cache TTL du dernier prix ;
- schéma enrichi, tests et huit documents de soutenance.

## À exécuter sur la machine de soutenance

Ces éléments sont des preuves d’exécution et ne peuvent pas être déclarés réussis sans Docker démarré :

1. lancer `docker compose up --build -d` et compléter les résultats réels du cahier de recette ;
2. déclencher le DAG et capturer le graphe, les logs Spark et les lignes SQL produites ;
3. capturer un pipeline GitHub Actions réussi et une branche de démonstration en échec ;
4. capturer le dashboard après génération de métriques ;
5. simuler une panne Kafka et capturer l’alerte ;
6. réaliser et dater un test de sauvegarde/restauration.

Le code et la documentation sont prêts pour ces essais. Les captures ne doivent pas être fabriquées : elles constituent les preuves attendues par le jury.
