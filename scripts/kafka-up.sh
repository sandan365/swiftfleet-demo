#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile kafka up -d kafka
LAB_CONTAINER="$(docker compose --profile kafka ps -q kafka)"
for LAB_ATTEMPT in $(seq 1 90); do
  LAB_HEALTH="$(docker inspect --format '{{.State.Health.Status}}' "$LAB_CONTAINER")"
  if [ "$LAB_HEALTH" = healthy ]; then
    .venv/bin/python run.py kafka-init
    exit 0
  fi
  sleep 2
done
docker compose --profile kafka logs --tail 50 kafka
echo 'Kafka did not become healthy in 180 seconds. Check available RAM and logs.'
exit 1
