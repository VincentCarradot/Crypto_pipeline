# Rapport d’analyse

## Contexte et besoin

La plateforme collecte les marchés CoinGecko, conserve un historique fiable et produit des statistiques quotidiennes. Le besoin combine une latence de l’ordre de la minute pour l’ingestion et un calcul batch quotidien reproductible. Le périmètre de démonstration vise 50 actifs, soit environ 72 000 événements/jour pour une collecte par minute. L’architecture peut augmenter le nombre de partitions et de workers sans modifier le contrat de message.

## Contraintes et choix

- CoinGecko est une dépendance externe soumise aux quotas : timeout, retry et backoff sont obligatoires.
- Kafka découple collecte et stockage, absorbe les pointes et assure une livraison au moins une fois.
- PostgreSQL fournit contraintes, index, idempotence et requêtes analytiques.
- Redis conserve le dernier prix pendant 24 h afin de calculer rapidement une variation, même après redémarrage du consumer.
- Spark matérialise le traitement distribué quotidien ; Airflow en gère l’ordre, les retries et le contrôle qualité.
- Docker Compose rend l’environnement identique sur les postes et en CI.
- Prometheus et Grafana fournissent mesure, diagnostic et alertes techniques.

Les objectifs sont une fraîcheur inférieure à cinq minutes, aucune perte silencieuse, une reprise automatique des incidents transitoires et un déploiement reproductible. La livraison *at-least-once* de Kafka est rendue idempotente par l’unicité `(crypto_id, timestamp)`.

## Sécurité et maintenabilité

Les secrets viennent de `.env`, ignoré par Git. Les images sont versionnées, les ports exposés sont documentés, et les services communiquent sur un réseau Docker privé. En production, il faut remplacer les identifiants de démonstration, utiliser un gestionnaire de secrets, TLS/SASL pour Kafka, TLS pour PostgreSQL et des comptes distincts à privilèges minimaux. Les modules séparés, tests automatisés, logs structurés et dashboards versionnés facilitent la reprise.

## Risques

| Risque | Impact | Probabilité | Réponse |
|---|---:|---:|---|
| API indisponible ou quota | Fort | Moyen | Timeout, retry exponentiel, métrique de fraîcheur |
| Kafka indisponible | Fort | Moyen | Healthcheck, retry, alerte `KafkaUnavailable` |
| Message invalide | Moyen | Moyen | Validation, enveloppe DLQ rejouable |
| PostgreSQL indisponible | Fort | Faible | Batch conservé, offsets non validés, alerte |
| Doublons après reprise | Moyen | Moyen | Contrainte unique et upsert |
| Saturation CPU/RAM/disque | Fort | Faible | cAdvisor, dashboard, capacité revue mensuellement |
| Secret publié | Fort | Faible | `.gitignore`, revue CI, rotation |
| Régression de déploiement | Moyen | Moyen | lint, tests, validation Compose et build CI |

## Limites assumées

Compose utilise un broker et une base uniques : il démontre les principes, pas la haute disponibilité. Spark est volontairement sur un master et un worker. Le passage en production demanderait plusieurs brokers, réplication ≥ 3, PostgreSQL répliqué, stockage durable partagé et orchestration Kubernetes.
