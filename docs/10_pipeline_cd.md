# Pipeline CD

Le workflow `.github/workflows/ci.yml` porte le flux CI/CD complet. Les jobs
`publish` et `deploy-production` sont strictement dépendants de `quality` et
`docker-build` : une CI en échec ne peut donc pas publier d'image ni déployer.

## Publication

Sur `main` ou un tag `v*`, les images `crypto-producer` et `crypto-consumer`
sont construites puis publiées dans GHCR. Chaque publication reçoit un tag SHA
immuable, un tag de version lorsqu'il s'agit d'un release, et `latest` sur
`main`. Le registre est authentifié avec `GITHUB_TOKEN` et la permission
`packages: write`.

## Déploiement et sécurité

Le job `deploy-production` est protégé par l'environnement GitHub
`production` et ne s'exécute qu'après une validation manuelle
(`workflow_dispatch`, entrée `deploy=true`). Il cible le runner GitHub
`[self-hosted, Windows, X64]`, qui constitue la machine de déploiement. Le
runner s'authentifie auprès de GHCR avec `GITHUB_TOKEN`; aucun secret n'est
versionné. Le propriétaire GitHub est converti en minuscules avant de former
les références Docker, conformément au format exigé par GHCR. Le workflow fixe
également `COMPOSE_PROJECT_NAME=crypto-pipeline` pour mettre à jour la pile
existante, indépendamment du nom du dossier de travail du runner.

La VM utilise `docker-compose.yaml` avec `docker-compose.prod.yaml` (ou le
miroir `deploy/docker-compose.prod.yml`). La variable `IMAGE_TAG` sélectionne
explicitement la version à exécuter.

## Smoke test et rollback

`scripts/healthcheck.ps1` attend les conteneurs healthy et vérifie les endpoints
Airflow, Prometheus et Grafana. Le résultat est conservé comme artefact GitHub
`deployment-evidence-<SHA>`. Un échec retourne un code non nul. Pour
restaurer une version connue :

```bash
GHCR_OWNER=vincentcarradot ROLLBACK_TAG=<tag-precedent> bash scripts/rollback.sh
```

Le rollback recrée les deux services applicatifs avec le tag précédent puis
relance le smoke test.

## Recette CD

| ID | Scénario | Résultat attendu |
|---|---|---|
| CD01 | CI valide sur `main` | Images publiées dans GHCR |
| CD02 | Test CI volontairement invalide | Publication et déploiement absents |
| CD03 | Déploiement avec tag valide | Services healthy |
| CD04 | Healthcheck post-déploiement en échec | Job en erreur |
| CD05 | Exécution du rollback | Ancienne version healthy restaurée |

Les preuves GitHub/GHCR (captures) doivent être ajoutées dans
`docs/evidences/cd/` après une exécution réelle avec les secrets configurés.
