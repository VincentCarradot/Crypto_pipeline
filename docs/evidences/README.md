# Preuves de validation

Ce dossier accueille les captures de soutenance. Les résultats textuels et valeurs mesurées sont centralisés dans `docs/09_resultats_tests.md`.

Captures à réaliser depuis les interfaces après le push GitHub :

- `01_docker_services.png` : `docker compose ps` avec services healthy ;
- `02_kafka_messages.png` : message JSON du topic `crypto-prices` ;
- `03_postgresql_data.png` : dernières lignes `crypto_prices` ;
- `04_dlq.png` : enveloppe du message `checklist-invalid-20260831` ;
- `05_spark_success.png` : application Spark terminée ;
- `06_airflow_dag.png` : trois tâches vertes du DAG Spark ;
- `07_grafana_dashboard.png` : dashboard Crypto Data Platform ;
- `08_prometheus_alert.png` : `KafkaUnavailable` ou `CryptoDataStale` firing ;
- `09_ci_success.png` et `10_ci_failure.png` : exécutions GitHub Actions réelles ;
- `11_ghcr_images.png` : packages et tags réellement publiés.

Ne pas fabriquer de capture. Les trois dernières preuves nécessitent un push et, pour le déploiement, les secrets de l’environnement GitHub `production`.
