#!/usr/bin/env bash
set -euo pipefail

: "${GHCR_OWNER:?GHCR_OWNER requis}"
export IMAGE_TAG="${IMAGE_TAG:-latest}"

docker compose -f docker-compose.yaml -f docker-compose.prod.yaml pull crypto-producer price-processor
docker compose -f docker-compose.yaml -f docker-compose.prod.yaml up -d --no-build
bash ./scripts/healthcheck.sh
