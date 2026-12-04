#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
.venv/bin/python -m compileall -q swiftfleet run.py airflow/dags
.venv/bin/python run.py test
if command -v docker >/dev/null 2>&1; then
  docker compose --profile kafka --profile monitoring config --quiet
else
  echo 'Docker not installed: Compose runtime checks skipped.'
fi
