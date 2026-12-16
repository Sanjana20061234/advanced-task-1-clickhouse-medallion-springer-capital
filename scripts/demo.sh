#!/usr/bin/env bash
set -euo pipefail

if [ ! -f .env ]; then
  python3 scripts/generate_env.py
fi

echo "1) Starting Docker Compose stack..."
docker compose up -d --build

echo "2) Bootstrapping Apache NiFi stream pipeline..."
python3 nifi/bootstrap_flow.py

echo "3) Triggering Airflow batch DAG and waiting for completion..."
RUN_ID="demo_batch_$(date +%s)"
docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse --run-id "$RUN_ID"
for i in $(seq 1 60); do
  STATE=$(docker exec medallion-airflow-scheduler python -c "
import json, subprocess
out = subprocess.check_output(['airflow', 'dags', 'list-runs', '-d', 'batch_customer_care_to_clickhouse', '-o', 'json'], text=True)
runs = json.loads(out)
m = next((r for r in runs if r['run_id'] == '$RUN_ID'), None)
print(m['state'] if m else 'queued')
")
  echo "   Batch DAG state: $STATE"
  if [ "$STATE" = "success" ]; then break; fi
  if [ "$STATE" = "failed" ]; then echo "Batch DAG failed!"; exit 1; fi
  sleep 3
done

echo "4) Replaying stream split (last 20%) via replayer -> NiFi -> ClickHouse..."
RATE="${REPLAY_RATE_EPS:-50}"
MAX_EVENTS="${REPLAY_MAX_EVENTS:-0}"
docker exec medallion-replayer python /app/replay.py --rate "$RATE" --max-events "$MAX_EVENTS"

echo "5) Waiting 8s for NiFi MergeContent (5s max bin age) to flush final batch to ClickHouse..."
sleep 8

echo "6) Running dbt silver + gold models & tests..."
docker exec medallion-airflow-scheduler dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

echo "7) Running full verification..."
bash scripts/verify.sh
