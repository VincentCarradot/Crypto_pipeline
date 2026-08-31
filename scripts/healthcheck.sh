#!/usr/bin/env bash
set -euo pipefail

compose_files=(-f docker-compose.yaml)
if [[ -f docker-compose.prod.yaml && -n "${GHCR_OWNER:-}" ]]; then
  compose_files+=(-f docker-compose.prod.yaml)
fi

required=(zookeeper kafka postgres redis airflow-scheduler airflow-webserver spark-master prometheus grafana)
deadline=$((SECONDS + ${HEALTHCHECK_TIMEOUT_SEC:-300}))

while (( SECONDS < deadline )); do
  failed=0
  for service in "${required[@]}"; do
    container_id=$(docker compose "${compose_files[@]}" ps -q "$service")
    if [[ -z "$container_id" ]]; then
      failed=1
      continue
    fi
    status=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$container_id")
    if [[ "$status" != "healthy" && "$status" != "running" ]]; then
      failed=1
    fi
  done
  if (( failed == 0 )); then
    curl --fail --silent --show-error http://localhost:3000/api/health >/dev/null
    curl --fail --silent --show-error http://localhost:9090/-/healthy >/dev/null
    curl --fail --silent --show-error http://localhost:8080/health >/dev/null
    docker compose "${compose_files[@]}" ps
    echo "Post-deployment healthcheck: OK"
    exit 0
  fi
  sleep 10
done

docker compose "${compose_files[@]}" ps
echo "Post-deployment healthcheck: ECHEC apres expiration du delai" >&2
exit 1
