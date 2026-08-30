# Plan de complétion — Projet Crypto Data Pipeline pour le Bloc 4

## Objectif

Transformer le projet **Crypto Data Pipeline** existant en un projet totalement exploitable pour la soutenance portant sur la **conception et le maintien d’une architecture DATA**.

Le projet possède déjà une bonne base :

- collecte depuis une API REST ;
- producer Python ;
- Apache Kafka ;
- consumer Python ;
- PostgreSQL ;
- Redis ;
- Apache Airflow ;
- Docker / Docker Compose ;
- plusieurs topics Kafka ;
- tables de stockage et de monitoring ;
- alertes métier ;
- incidents techniques réels rencontrés.

L’objectif est maintenant de compléter ce qui manque afin de pouvoir produire **tous les livrables attendus** et démontrer chaque compétence du Bloc 4.

---

# 1. Architecture cible du projet

Architecture finale recommandée :

```text
                           ┌─────────────────┐
                           │ CoinGecko API   │
                           └────────┬────────┘
                                    │
                                    ▼
                           ┌─────────────────┐
                           │ Producer Python │
                           └────────┬────────┘
                                    │
                                    ▼
                    ┌──────────────────────────────┐
                    │            Kafka             │
                    │                              │
                    │ - crypto-prices              │
                    │ - crypto-processed           │
                    │ - crypto-alerts              │
                    │ - crypto-dlq                 │
                    └──────────────┬───────────────┘
                                   │
                    ┌──────────────┴──────────────┐
                    │                             │
                    ▼                             ▼
            ┌───────────────┐             ┌───────────────┐
            │ Consumer      │             │ Spark /       │
            │ Python        │             │ PySpark       │
            └───────┬───────┘             └───────┬───────┘
                    │                             │
                    └──────────────┬──────────────┘
                                   ▼
                           ┌───────────────┐
                           │ PostgreSQL    │
                           │               │
                           │ crypto_prices │
                           │ daily_stats   │
                           │ alerts        │
                           │ monitoring    │
                           └───────┬───────┘
                                   │
                   ┌───────────────┴────────────────┐
                   │                                │
                   ▼                                ▼
           ┌───────────────┐               ┌───────────────┐
           │ Airflow       │               │ Grafana       │
           │ Orchestration │               │ Supervision   │
           └───────────────┘               └───────┬───────┘
                                                   │
                                            Prometheus
```

Le tout doit être déployable avec :

```text
Docker / Docker Compose
        +
Git / GitHub
        +
GitHub Actions
```

---

# 2. Ce qui existe déjà

## Collecte de données

Déjà exploitable :

- récupération des données CoinGecko ;
- environ 50 cryptomonnaies ;
- récupération périodique ;
- API REST ;
- producer Python.

À conserver dans le dossier.

## Kafka

Déjà exploitable :

- Kafka ;
- Zookeeper ;
- plusieurs partitions ;
- plusieurs topics.

Topics existants :

```text
crypto-prices
crypto-processed
crypto-alerts
DLQ
```

À documenter précisément :

- rôle de chaque topic ;
- nombre de partitions ;
- politique de rétention ;
- format des messages ;
- clé Kafka utilisée ;
- stratégie de gestion des erreurs.

## Consumer Python

Déjà exploitable :

- validation des messages ;
- transformation ;
- enrichissement ;
- calculs ;
- insertion dans PostgreSQL ;
- détection d’alertes.

À formaliser dans la documentation.

## PostgreSQL

Déjà exploitable.

Tables connues :

```text
crypto_prices
daily_crypto_stats
pipeline_monitoring
price_alerts
```

Il faut maintenant fournir un vrai **schéma de données documenté**.

## Redis

Présent dans l’architecture.

Il faut préciser son rôle exact.

Exemples possibles :

- cache des derniers prix ;
- stockage temporaire ;
- limitation des appels API ;
- conservation du dernier état connu ;
- comparaison rapide entre deux observations.

Ne pas conserver Redis simplement "parce qu'il est déjà dans Docker".

Son utilité doit être justifiée.

## Airflow

Déjà présent.

Il faut montrer au moins un DAG réellement exploitable.

Exemple :

```text
start
  │
  ▼
check_postgresql
  │
  ▼
compute_daily_statistics
  │
  ▼
data_quality_check
  │
  ▼
cleanup
  │
  ▼
end
```

## Docker

Déjà présent.

À améliorer pour que l’environnement soit facilement reproductible.

Le projet doit pouvoir idéalement être lancé avec :

```bash
docker compose up -d
```

---

# 3. Éléments manquants prioritaires

## 3.1 Ajouter Spark / PySpark

### Pourquoi

Le projet couvre déjà :

- traitement temps réel avec Kafka ;
- orchestration avec Airflow.

Il manque une vraie démonstration de **traitement distribué**.

Spark permet de couvrir cette partie.

### Traitement recommandé

Créer un job :

```text
spark/jobs/daily_crypto_stats.py
```

Objectif :

- récupérer les données d’une journée ;
- agréger les données par cryptomonnaie ;
- calculer les statistiques ;
- enregistrer le résultat dans PostgreSQL.

Calculs possibles :

```text
prix_min
prix_max
prix_moyen
prix_median
volume_moyen
variation_24h_moyenne
nombre_observations
écart_type
volatilité
```

### Résultat attendu

Alimenter :

```text
daily_crypto_stats
```

Exemple :

```sql
CREATE TABLE daily_crypto_stats (
    stat_date DATE NOT NULL,
    crypto_id VARCHAR(100) NOT NULL,
    avg_price NUMERIC,
    min_price NUMERIC,
    max_price NUMERIC,
    avg_volume NUMERIC,
    avg_change_24h NUMERIC,
    volatility NUMERIC,
    observation_count INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (stat_date, crypto_id)
);
```

### Intégration à Airflow

Créer un DAG Airflow exécutant le job Spark.

```text
Kafka/PostgreSQL
       │
       ▼
     Spark
       │
       ▼
daily_crypto_stats
```

Livrables associés :

- code PySpark ;
- capture d’exécution ;
- logs ;
- statistiques produites ;
- explication du choix Spark.

---

## 3.2 Mettre en place un pipeline CI/CD

### Outil recommandé

**GitHub Actions**

Créer :

```text
.github/workflows/ci.yml
```

### Pipeline minimal

À chaque push ou pull request :

```text
Checkout
   │
   ▼
Installation Python
   │
   ▼
Installation dépendances
   │
   ▼
Lint
   │
   ▼
Tests unitaires
   │
   ▼
Tests d’intégration
   │
   ▼
Build Docker
```

### Pipeline amélioré

```text
Push / Pull Request
        │
        ▼
   Tests Python
        │
        ▼
      Lint
        │
        ▼
Tests intégration
        │
        ▼
Build images Docker
        │
        ▼
Scan / validation
        │
        ▼
Publication image
        │
        ▼
Déploiement environnement
```

### À fournir

- fichier `.github/workflows/ci.yml` ;
- captures d’un pipeline réussi ;
- capture d’un pipeline en erreur ;
- explication des étapes ;
- stratégie de branches ;
- règle de déclenchement.

---

## 3.3 Ajouter un système de supervision

### Outils recommandés

```text
Prometheus
Grafana
```

Optionnel :

```text
Alertmanager
```

### Services à surveiller

#### Kafka

- broker disponible ;
- nombre de messages ;
- consumer lag ;
- messages consommés ;
- messages en erreur ;
- taille des topics.

#### PostgreSQL

- disponibilité ;
- nombre de connexions ;
- temps de réponse ;
- taille de la base ;
- nombre d’erreurs ;
- espace disque.

#### Producer

- messages produits ;
- fréquence de collecte ;
- erreurs API ;
- latence API ;
- dernière collecte réussie.

#### Consumer

- messages consommés ;
- messages rejetés ;
- messages DLQ ;
- temps de traitement ;
- dernière consommation réussie.

#### Infrastructure Docker

- CPU ;
- RAM ;
- espace disque ;
- état des containers.

---

## 3.4 Créer un dashboard Grafana

Créer au minimum un dashboard :

### Dashboard — Crypto Data Platform

Widgets suggérés :

```text
Messages Kafka / minute
Consumer lag
Messages DLQ
Nombre d’erreurs
Dernière collecte réussie
Temps moyen de traitement
CPU
RAM
PostgreSQL connections
Taille de la base
```

Préparer des captures du dashboard pour la soutenance.

---

## 3.5 Mettre en place des alertes techniques

Créer au minimum 3 alertes.

Exemples :

```text
Consumer lag > seuil
Absence de données depuis plus de 5 minutes
Kafka indisponible
```

Autres alertes possibles :

```text
PostgreSQL indisponible
Taux d’erreur > 5 %
DLQ > 10 messages
RAM > 90 %
Disque > 85 %
```

---

## 3.6 Formaliser la gestion de la DLQ

La DLQ existe déjà mais doit être documentée.

Créer un vrai processus :

```text
Message Kafka
     │
     ▼
Validation
     │
     ├── valide ─────► traitement
     │
     └── invalide ───► crypto-dlq
                          │
                          ▼
                     investigation
                          │
                          ▼
                     correction
                          │
                          ▼
                     réinjection
```

Documenter :

- les erreurs envoyées en DLQ ;
- le format du message ;
- le motif d’erreur ;
- la date ;
- la source ;
- la possibilité de rejouer le message.

---

# 4. Rapport d’analyse à créer

Créer :

```text
docs/01_rapport_analyse.md
```

Le rapport doit expliquer **pourquoi cette architecture a été conçue ainsi**.

Contenu :

- contexte ;
- besoin fonctionnel ;
- besoin technique ;
- contraintes ;
- volumes ;
- latence ;
- résilience ;
- scalabilité ;
- sécurité ;
- maintenabilité ;
- analyse des risques.

Exemple de matrice :

| Risque | Impact | Probabilité | Solution |
|---|---:|---:|---|
| API indisponible | Fort | Moyen | Retry |
| Kafka indisponible | Fort | Moyen | Healthcheck + alerting |
| Message invalide | Moyen | Moyen | DLQ |
| PostgreSQL indisponible | Fort | Faible | Retry + monitoring |
| Saturation disque | Fort | Faible | Monitoring |
| Bug de déploiement | Moyen | Moyen | CI/CD |

---

# 5. Présentation des composants

Créer :

```text
docs/02_composants_architecture.md
```

Pour chaque composant :

```text
Nom
Rôle
Pourquoi ce choix
Alternatives
Avantages
Limites
Configuration
Interactions avec les autres composants
```

Composants :

```text
Python
CoinGecko
Kafka
Zookeeper
PostgreSQL
Redis
Airflow
Spark
Docker
Prometheus
Grafana
GitHub Actions
```

---

# 6. Schéma de données

Créer :

```text
docs/03_schema_donnees.md
```

Tables minimales :

```text
crypto_prices
daily_crypto_stats
price_alerts
pipeline_monitoring
```

Exemple :

```text
crypto_prices
------------------------
id
crypto_id
symbol
price
market_cap
volume_24h
change_24h
event_timestamp
ingestion_timestamp

daily_crypto_stats
------------------------
stat_date
crypto_id
avg_price
min_price
max_price
avg_volume
volatility
observation_count

price_alerts
------------------------
id
crypto_id
alert_type
threshold
observed_value
event_timestamp

pipeline_monitoring
------------------------
id
component
status
message_count
error_count
processing_time
timestamp
```

Ajouter :

- clés primaires ;
- index ;
- contraintes ;
- types ;
- relations ;
- justification des choix.

---

# 7. Pipelines de traitement à présenter

## Pipeline 1 — Temps réel Kafka

```text
CoinGecko
   │
   ▼
Producer
   │
   ▼
Kafka
   │
   ▼
Consumer
   │
   ▼
Validation
   │
   ├── OK ─────► PostgreSQL
   │
   └── KO ─────► DLQ
```

## Pipeline 2 — Orchestration Airflow

```text
Airflow
   │
   ▼
Check DB
   │
   ▼
Run Spark job
   │
   ▼
Data Quality
   │
   ▼
Generate statistics
```

## Pipeline 3 — Traitement distribué Spark

```text
crypto_prices
      │
      ▼
    Spark
      │
      ▼
agrégations
      │
      ▼
daily_crypto_stats
```

---

# 8. Tests à créer

Créer :

```text
tests/
docs/07_cahier_recette_tests.md
```

## Tests unitaires

```text
test_api_parser
test_message_validation
test_crypto_enrichment
test_alert_detection
test_timestamp_conversion
test_database_mapping
```

Utiliser `pytest`.

## Tests d’intégration

Tester :

```text
Producer → Kafka
Kafka → Consumer
Consumer → PostgreSQL
Airflow → Spark
Spark → PostgreSQL
```

## Tests de données

```text
price > 0
crypto_id non NULL
timestamp valide
pas de doublon
volume >= 0
```

## Tests de résilience

Simuler :

```text
Kafka arrêté
PostgreSQL arrêté
API indisponible
message malformé
consumer arrêté
```

## Tests de performance

Mesurer :

```text
messages / seconde
latence moyenne
temps traitement
CPU
RAM
```

---

# 9. Cahier de recette

| ID | Fonction | Test | Résultat attendu | Résultat réel | Statut |
|---|---|---|---|---|---|
| T01 | API | Appel CoinGecko | HTTP 200 | À renseigner | À tester |
| T02 | Kafka | Envoi message | Message reçu | À renseigner | À tester |
| T03 | Consumer | Traitement | Insertion DB | À renseigner | À tester |
| T04 | Validation | Message invalide | DLQ | À renseigner | À tester |
| T05 | Spark | Agrégation | Stats créées | À renseigner | À tester |
| T06 | Airflow | DAG quotidien | Success | À renseigner | À tester |
| T07 | Monitoring | Kafka down | Alerte | À renseigner | À tester |

---

# 10. Documentation technique

Créer :

```text
docs/06_documentation_technique.md
```

Elle doit permettre à une autre personne de reprendre le projet.

Prévoir :

- prérequis ;
- installation ;
- configuration ;
- variables d’environnement ;
- démarrage ;
- arrêt ;
- logs ;
- troubleshooting ;
- ports ;
- dépendances ;
- sauvegarde ;
- restauration.

Exemple :

```bash
git clone ...
cd crypto-data-platform
docker compose up -d
docker compose ps
```

Créer également :

```text
.env.example
```

Ne jamais versionner les vrais secrets.

---

# 11. Feuille de route d’exploitation

Créer :

```text
docs/05_feuille_route_exploitation.md
```

## Quotidien

- vérifier les pipelines ;
- contrôler les alertes ;
- contrôler la DLQ ;
- vérifier la fraîcheur des données.

## Hebdomadaire

- contrôler l’espace disque ;
- contrôler les erreurs Kafka ;
- analyser les logs ;
- contrôler les volumes.

## Mensuel

- mettre à jour les dépendances ;
- analyser la capacité ;
- faire une revue sécurité ;
- nettoyer l’historique ;
- revoir les seuils d’alerte.

## Sauvegarde

Documenter :

- quoi sauvegarder ;
- fréquence ;
- rétention ;
- restauration.

Minimum :

- PostgreSQL ;
- configurations ;
- dashboards Grafana.

---

# 12. Méthodologie d’investigation d’incident

Créer :

```text
docs/08_gestion_incident.md
```

Utiliser un vrai incident du projet :

```text
ECONNREFUSED kafka:29092
```

Structure :

1. détection ;
2. symptômes ;
3. hypothèses ;
4. investigation ;
5. cause racine ;
6. correction ;
7. validation ;
8. prévention.

Commandes utiles :

```bash
docker compose ps
docker compose logs kafka
docker network inspect crypto_network
nc -zv kafka 29092
```

Prévention possible :

```text
healthchecks
monitoring
tests d’intégration
alerting
documentation
```

---

# 13. Ajouter des Healthchecks Docker

Pour chaque service critique :

```yaml
healthcheck:
  test: ...
  interval: 30s
  timeout: 10s
  retries: 5
```

Services prioritaires :

```text
Kafka
PostgreSQL
Redis
Airflow
```

---

# 14. Gestion des logs

Uniformiser les logs Python.

Format :

```text
timestamp
service
level
event
crypto_id
message
```

Exemple :

```text
2026-08-30 14:32:12 | consumer | ERROR | validation_failed | bitcoin | missing price
```

Niveaux :

```text
DEBUG
INFO
WARNING
ERROR
CRITICAL
```

---

# 15. Gestion des erreurs et Retry

Ajouter :

- retry API ;
- retry PostgreSQL ;
- retry Kafka ;
- timeout ;
- backoff exponentiel.

Exemple :

```text
tentative 1 → attente 2 sec
tentative 2 → attente 4 sec
tentative 3 → attente 8 sec
```

Après échec définitif :

```text
log + alerte + DLQ si nécessaire
```

---

# 16. Sécurité

Prévoir une section sécurité :

- variables d’environnement ;
- aucun mot de passe dans Git ;
- `.gitignore` ;
- utilisateur PostgreSQL dédié ;
- principe du moindre privilège ;
- ports exposés uniquement si nécessaires ;
- rotation des secrets.

---

# 17. Versionnement Git

Formaliser une stratégie simple :

```text
main
feature/*
fix/*
```

ou :

```text
main
develop
feature/*
fix/*
```

Documenter :

- branches ;
- commits ;
- Pull Requests ;
- déclenchement CI/CD.

---

# 18. README principal

Créer un vrai `README.md` contenant :

- présentation du projet ;
- contexte ;
- architecture ;
- technologies ;
- installation ;
- lancement ;
- arborescence ;
- pipelines ;
- monitoring ;
- tests ;
- CI/CD ;
- documentation.

---

# 19. Arborescence finale recommandée

```text
crypto-data-platform/
│
├── README.md
├── docker-compose.yml
├── .env.example
├── requirements.txt
│
├── producer/
│   ├── producer.py
│   └── ...
│
├── consumer/
│   ├── consumer.py
│   └── ...
│
├── spark/
│   └── jobs/
│       └── daily_crypto_stats.py
│
├── airflow/
│   └── dags/
│       └── crypto_daily_pipeline.py
│
├── database/
│   ├── init.sql
│   └── migrations/
│
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── data_quality/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
└── docs/
    ├── 01_rapport_analyse.md
    ├── 02_composants_architecture.md
    ├── 03_schema_donnees.md
    ├── 04_pipelines.md
    ├── 05_feuille_route_exploitation.md
    ├── 06_documentation_technique.md
    ├── 07_cahier_recette_tests.md
    └── 08_gestion_incident.md
```

---

# 20. Correspondance avec les exigences du Bloc 4

| Compétence / livrable | Élément du projet | Reste à faire |
|---|---|---|
| Rapport d’analyse | Contexte Crypto | Formaliser |
| Présentation architecture | Kafka, PostgreSQL, Airflow, Redis, Docker | Justifier les choix |
| Schéma de données | Tables PostgreSQL | Faire schéma et documentation |
| Pipeline temps réel | Kafka + Python | Déjà présent, documenter |
| Orchestration | Airflow | Créer DAG complet |
| Calcul distribué | Spark | **À ajouter** |
| CI/CD | GitHub Actions | **À ajouter** |
| Supervision | Monitoring partiel | **Prometheus/Grafana à ajouter** |
| Alertes | Alertes métier existantes | Ajouter alertes techniques |
| Feuille de route | Docker / exploitation | À formaliser |
| Documentation technique | Partielle | À formaliser |
| Cahier de recette | Tests informels | À créer |
| Gestion incident | Incidents réels | Formaliser un cas |
| Maintenabilité | Docker/Git | Logs, healthchecks, retries |
| Sécurité | Limitée | Secrets + droits + documentation |

---

# 21. Priorités

## PRIORITÉ 1 — Obligatoire

- [ ] Ajouter Spark / PySpark
- [ ] Créer un vrai DAG Airflow
- [ ] Ajouter GitHub Actions
- [ ] Ajouter Prometheus
- [ ] Ajouter Grafana
- [ ] Créer un dashboard de supervision
- [ ] Créer des alertes techniques
- [ ] Formaliser les tests
- [ ] Formaliser l’incident Kafka
- [ ] Documenter le schéma de données

## PRIORITÉ 2 — Très important

- [ ] Ajouter healthchecks Docker
- [ ] Ajouter gestion des retries
- [ ] Uniformiser les logs
- [ ] Formaliser la DLQ
- [ ] Créer `.env.example`
- [ ] Sécuriser les secrets
- [ ] Documenter Redis
- [ ] Créer README complet
- [ ] Créer feuille de route d’exploitation

## PRIORITÉ 3 — Bonus

- [ ] Tests de performance
- [ ] Alertmanager
- [ ] Sauvegarde automatique PostgreSQL
- [ ] Politique de rétention Kafka
- [ ] Scan de sécurité dans GitHub Actions
- [ ] Publication automatique des images Docker
- [ ] Dashboard métier supplémentaire

---

# 22. Livrables finaux à avoir le jour de la soutenance

- [ ] rapport d’analyse ;
- [ ] architecture globale ;
- [ ] description des composants ;
- [ ] schéma de données ;
- [ ] pipeline Kafka ;
- [ ] pipeline Airflow ;
- [ ] traitement Spark ;
- [ ] pipeline CI/CD ;
- [ ] dashboard Grafana ;
- [ ] alertes techniques ;
- [ ] feuille de route d’exploitation ;
- [ ] documentation technique ;
- [ ] cahier de recette ;
- [ ] résultats des tests ;
- [ ] étude d’un incident réel ;
- [ ] repository Git propre ;
- [ ] environnement Docker reproductible.

---

# 23. Démonstration idéale pendant la soutenance

```text
1. docker compose up
        ↓
2. Vérifier que les services sont UP
        ↓
3. Producer récupère CoinGecko
        ↓
4. Message visible dans Kafka
        ↓
5. Consumer traite le message
        ↓
6. Donnée visible dans PostgreSQL
        ↓
7. Airflow exécute le DAG
        ↓
8. Spark calcule daily_crypto_stats
        ↓
9. Statistiques visibles dans PostgreSQL
        ↓
10. Grafana affiche les métriques
        ↓
11. Simuler une panne
        ↓
12. Montrer l’alerte
```

---

# 24. Définition de "projet terminé"

Le projet peut être considéré comme prêt pour le Bloc 4 lorsque :

```text
[✓] ingestion temps réel fonctionnelle
[✓] stockage fonctionnel
[✓] orchestration fonctionnelle
[✓] calcul distribué fonctionnel
[✓] CI/CD fonctionnel
[✓] monitoring fonctionnel
[✓] alerting fonctionnel
[✓] tests documentés
[✓] exploitation documentée
[✓] incident documenté
[✓] architecture reproductible
```

Le jury doit pouvoir constater que tu sais :

1. analyser un besoin ;
2. concevoir une architecture ;
3. justifier les choix techniques ;
4. construire plusieurs types de pipelines ;
5. industrialiser le déploiement ;
6. surveiller l’infrastructure ;
7. tester la solution ;
8. exploiter la plateforme ;
9. investiguer une panne ;
10. documenter le système.
