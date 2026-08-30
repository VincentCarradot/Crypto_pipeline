# Gestion d’incident — `ECONNREFUSED kafka:29092`

## Détection et symptômes

Le producer ou consumer journalise un refus de connexion ; aucune nouvelle donnée n’arrive et, après cinq minutes, l’alerte de fraîcheur se déclenche. L’exporter Kafka peut aussi devenir `down`.

## Investigation

1. Borner l’incident : heure de début, services touchés, dernière donnée et lag.
2. Tester les hypothèses dans l’ordre : conteneur arrêté, healthcheck rouge, mauvais listener, résolution DNS/réseau, saturation.
3. Recueillir les preuves avant modification.

```bash
docker compose ps
docker compose logs --since 15m kafka
docker compose logs --since 15m crypto-producer price-processor
docker compose exec crypto-producer python -c "import socket; print(socket.gethostbyname('kafka')); print(socket.create_connection(('kafka',29092),5))"
docker network inspect crypto-pipeline_crypto_network
```

## Cause racine observée et correction

Le cas typique est une utilisation du listener hôte `localhost:9092` depuis un conteneur, ou un démarrage avant disponibilité du broker. Dans le réseau Compose, l’adresse correcte est `kafka:29092` et `KAFKA_ADVERTISED_LISTENERS` doit annoncer cette adresse pour le listener interne. Le Compose applique cette configuration, un healthcheck et `depends_on: condition: service_healthy`. Les clients effectuent aussi un backoff borné à 30 secondes.

## Validation et prévention

Redémarrer uniquement le service fautif, vérifier le retour à `healthy`, la reconnexion, la baisse du lag et une nouvelle ligne PostgreSQL. Confirmer que les offsets non validés ont été rejoués sans doublons. Clore avec durée, impact et preuves.

Prévention : validation Compose en CI, test d’intégration de connectivité, alerte Kafka, tableau de bord, runbook et règle claire : `localhost:9092` depuis l’hôte, `kafka:29092` depuis les conteneurs.
