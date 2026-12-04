#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
LAB_PYTHON="${LAB_PYTHON:-python3.11}"
"$LAB_PYTHON" -c 'import sys; assert sys.version_info[:2] in [(3,11),(3,12)]'
if [ ! -d .airflow-venv ]; then "$LAB_PYTHON" -m venv .airflow-venv; fi
LAB_VERSION="$(.airflow-venv/bin/python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
.airflow-venv/bin/python -m pip install --upgrade pip
.airflow-venv/bin/python -m pip install 'apache-airflow==2.11.0' --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-${LAB_VERSION}.txt"
echo 'Installed in an isolated environment. Start with: bash scripts/airflow.sh'
