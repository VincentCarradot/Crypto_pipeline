#!/usr/bin/env bash
set -euo pipefail

: "${GHCR_OWNER:?GHCR_OWNER requis}"
: "${ROLLBACK_TAG:?ROLLBACK_TAG requis, par exemple v1.0.0}"

export IMAGE_TAG="$ROLLBACK_TAG"
docker compose -f docker-compose.yaml -f docker-compose.prod.yaml pull crypto-producer price-processor
docker compose -f docker-compose.yaml -f docker-compose.prod.yaml up -d --no-build crypto-producer price-processor
bash ./scripts/healthcheck.sh
