#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
LAB_PYTHON="${LAB_PYTHON:-python3.11}"
LAB_PROFILE="${1:-core}"
case "$LAB_PROFILE" in core|ml|full) ;; *) echo 'Use core, ml or full'; exit 1 ;; esac
"$LAB_PYTHON" -c 'import sys; assert sys.version_info[:2] in [(3,11),(3,12)], "Use Python 3.11 or 3.12"'
if [ ! -d .venv ]; then "$LAB_PYTHON" -m venv .venv; fi
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r "requirements-${LAB_PROFILE}.txt"
.venv/bin/python run.py init
echo 'Ready. Activate with: source .venv/bin/activate'
