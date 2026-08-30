# Documentation technique

## Prérequis et démarrage

Docker Desktop/Compose v2, Git, 8 Go de RAM disponibles et les ports 3000, 5432, 8080, 8082, 9090, 9092 libres.

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Remplacer les mots de passe et générer une clé Fernet avant le démarrage. Interfaces : Airflow `http://localhost:8080`, Spark `http://localhost:8082`, Prometheus `http://localhost:9090`, Grafana `http://localhost:3000`.

## Commandes utiles

```bash
docker compose logs -f crypto-producer price-processor
docker compose logs airflow-scheduler spark-master spark-worker
docker compose exec postgres psql -U airflow -d cryptowatch_db
docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --all-groups --describe
docker compose stop
docker compose down
```

`docker compose down -v` supprime définitivement les volumes ; effectuer une sauvegarde avant. Pour appliquer le DDL à un volume existant : `docker compose exec -T postgres psql -U airflow -d cryptowatch_db < sql/init.sql` depuis un shell compatible, ou recréer la base en environnement de démonstration.

## Variables importantes

PostgreSQL : `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`. Airflow : compte admin et `AIRFLOW_FERNET_KEY`. Pipeline : `KAFKA_BOOTSTRAP`, topics, `FILTER_IDS`, intervalles et tailles de batch. Spark : cœurs et mémoire. Grafana : compte admin. `.env` n’est jamais versionné.

## Diagnostic

- `ECONNREFUSED kafka:29092` : vérifier santé, listener interne et réseau.
- Données absentes : logs producer, métrique de fraîcheur, topic puis lag consumer.
- Batch bloqué : santé PostgreSQL, droits, espace disque ; le batch reste en mémoire et l’offset n’est pas validé.
- DAG Spark en échec : vérifier master/worker, téléchargement du driver JDBC, date logique et lignes source.
- Dashboard vide : ouvrir `Targets` dans Prometheus et contrôler les endpoints des applications/exporters.

La restauration et les routines sont détaillées dans [05_feuille_route_exploitation.md](05_feuille_route_exploitation.md).
