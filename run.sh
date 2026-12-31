#!/usr/bin/env bash
# Usage:
#   ./run.sh 2017-11-24 [END_DATE]   run the pipeline locally
#   ./run.sh report                  run the analytics queries
#   ./run.sh test                    run pytest
#   ./run.sh airflow                 start Airflow in Docker
set -euo pipefail
cd "$(dirname "$0")"

usage() { sed -n '2,6p' "$0"; exit 1; }
[ $# -ge 1 ] || usage

if [ "$1" = "airflow" ]; then
    mkdir -p data logs
    echo "AIRFLOW_UID=$(id -u)" > .env
    exec docker compose up --build
fi

if [ ! -d .venv ]; then
    python3 -m venv .venv
fi
if [ ! -f .venv/.installed ] || [ requirements-dev.txt -nt .venv/.installed ] || [ requirements.txt -nt .venv/.installed ]; then
    .venv/bin/pip install -q -r requirements-dev.txt
    touch .venv/.installed
fi

case "$1" in
    test)   exec .venv/bin/python -m pytest -q ;;
    report) exec .venv/bin/python -m src.report ;;
    *)      exec .venv/bin/python -m src.run "$@" ;;
esac
