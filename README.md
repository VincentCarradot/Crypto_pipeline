# Crypto Pipeline

Pipeline de données conteneurisé qui collecte des prix de cryptomonnaies depuis
CoinGecko, les publie dans Kafka, les traite puis les stocke dans PostgreSQL.
Airflow orchestre une analyse quotidienne et génère des rapports CSV et PNG.

## Architecture

```text
CoinGecko
    |
    v
Producer Python -> Kafka -> Consumer Python -> PostgreSQL
                                             |
                                             v
                                           Airflow
                                             |
                                             v
                                      Rapports quotidiens
```

## Technologies

- Python 3.11
- Apache Kafka et ZooKeeper
- PostgreSQL 15
- Apache Airflow 2.9.3
- Redis
- Docker Compose

## Structure

```text
.
|-- airflow/
|   |-- dags/                 # DAG d'analyse quotidienne
|   |-- Dockerfile
|   `-- requirements.txt
|-- consumers/                # Traitement Kafka et stockage PostgreSQL
|-- kafka/scripts/            # Création des topics
|-- producers/                # Collecte CoinGecko
|-- sql/init.sql              # Initialisation de la base
|-- docker-compose.yaml
`-- .env.example
```

## Prérequis

- Docker Desktop avec Docker Compose v2
- Git

## Démarrage

1. Créer la configuration locale :

   ```bash
   cp .env.example .env
   ```

   Sous PowerShell :

   ```powershell
   Copy-Item .env.example .env
   ```

2. Remplacer au minimum `POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD` et
   `AIRFLOW_FERNET_KEY` dans `.env`.

3. Construire et démarrer les services :

   ```bash
   docker compose up --build -d
   ```

4. Vérifier leur état :

   ```bash
   docker compose ps
   docker compose logs -f crypto-producer price-processor
   ```

L'interface Airflow est disponible sur <http://localhost:8080>. Les identifiants
sont ceux définis dans `.env`.

## Topics Kafka

- `crypto-prices` : données brutes collectées
- `crypto-processed` : réservé aux données transformées
- `crypto-alerts` : alertes de prix, volume et volatilité
- `dead-letter-queue` : messages invalides

## Arrêt

```bash
docker compose down
```

Pour supprimer également les volumes et les données locales :

```bash
docker compose down -v
```

## Sécurité

Le fichier `.env` est ignoré par Git. Ne publiez jamais de mots de passe, clés
API, clés Fernet, exports de base de données ou journaux Airflow dans le dépôt.
