#!/usr/bin/env bash
# Wait until the Airflow API server answers its health endpoint (used by `make up`).
set -euo pipefail

base_url="${AIRFLOW_URL:-http://localhost:8080}"
for _ in $(seq 1 60); do
  if curl -fsS "${base_url}/api/v2/monitor/health" >/dev/null 2>&1; then
    echo "Airflow UI:  ${base_url}  (login: airflow / airflow)"
    echo "Mailpit:     http://localhost:8025  (alert and report emails)"
    exit 0
  fi
  sleep 5
done

echo "Airflow was not healthy after 5 minutes." >&2
echo "Check: docker compose logs airflow-init airflow-apiserver" >&2
exit 1
