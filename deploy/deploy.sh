#!/usr/bin/env bash
set -euo pipefail

# Keep one canonical implementation while exposing the layout documented for
# the jury (deploy/deploy.sh + deploy/docker-compose.prod.yml).
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."
exec bash scripts/deploy.sh
