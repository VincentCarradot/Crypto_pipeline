# Composants de l’architecture

| Composant | Rôle et justification | Alternative / limite | Interaction principale |
|---|---|---|---|
| Python | Collecte et validation, écosystème data mature | Java offre plus de débit mais plus de code | CoinGecko, Kafka, PostgreSQL |
| CoinGecko | Source REST publique de marchés crypto | API payante pour des SLA contractuels | Producer |
| Kafka | Buffer durable, partitionné et rejouable | RabbitMQ, moins orienté journal d’événements | Producer → consumer/DLQ |
| ZooKeeper | Coordination requise par la configuration Kafka 7.6 | KRaft supprimera cette dépendance | Kafka |
| PostgreSQL | Stockage relationnel, contraintes et SQL analytique | Entrepôt cloud à grande échelle | Consumer, Spark, Airflow |
| Redis | Cache TTL 24 h du dernier prix par actif | Mémoire locale perdue au redémarrage | Consumer |
| Airflow | Planification, dépendances, retries, qualité | Dagster/Prefect | PostgreSQL et Spark |
| Spark 3.5 | Agrégations distribuées et statistiques | SQL suffit au volume actuel ; Spark démontre la montée en charge | PostgreSQL → `daily_crypto_stats` |
| Docker Compose | Reproductibilité locale et réseau isolé | Kubernetes pour HA et autoscaling | Tous les services |
| Prometheus | Collecte temporelle et évaluation des règles | Datadog, solution SaaS | Exporters et applications |
| Grafana | Dashboard versionné et provisionné | UI Prometheus moins riche | Prometheus |
| GitHub Actions | Contrôles automatiques avant fusion | GitLab CI/Jenkins | dépôt et Docker |

## Configuration et échanges

Kafka est joignable en interne sur `kafka:29092` et depuis l’hôte sur `localhost:9092`. Les messages sont JSON, avec la clé Kafka `symbol` pour conserver l’ordre par actif. `crypto-prices` possède 3 partitions, `crypto-processed` 2, les alertes et la DLQ 1. La rétention par défaut du broker convient à la démonstration ; une production doit définir explicitement `retention.ms` selon les exigences de rejeu.

Le consumer ne valide l’offset qu’après le commit PostgreSQL. Redis n’est pas la source de vérité : sa perte n’empêche jamais l’ingestion. Spark lit la journée ciblée via JDBC, écrit une table de staging puis effectue un upsert atomique.
