#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --build
docker compose exec worker-1 python scripts/secret.py
docker compose exec worker-1 python scripts/deploy.py
