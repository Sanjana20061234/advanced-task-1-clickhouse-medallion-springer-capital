#!/usr/bin/env bash
set -euo pipefail

if [ -f .env ]; then
  set -a
  source .env
  set +a
fi

CH_USER="${CLICKHOUSE_USER:-ch_admin}"
CH_PASS="${CLICKHOUSE_PASSWORD:-}"

ch_query() {
  docker exec medallion-clickhouse clickhouse-client \
    --user "$CH_USER" --password "$CH_PASS" --query "$1"
}

echo "=== 1. Medallion Layer Counts ==="
BRONZE_BATCH=$(ch_query "SELECT count() FROM bronze.emails_batch")
BRONZE_STREAM=$(ch_query "SELECT count() FROM bronze.emails_stream")
SILVER_COUNT=$(ch_query "SELECT count() FROM silver.emails FINAL")
SILVER_DISTINCT=$(ch_query "SELECT uniqExact(email_key) FROM silver.emails FINAL")
SILVER_REJECTED=$(ch_query "SELECT count() FROM silver.emails_rejected")
GOLD_DAILY=$(ch_query "SELECT count() FROM gold.daily_email_volume")
GOLD_PROD=$(ch_query "SELECT count() FROM gold.product_satisfaction")
GOLD_TYPE=$(ch_query "SELECT count() FROM gold.email_type_breakdown")
GOLD_THREAD=$(ch_query "SELECT count() FROM gold.thread_summary")
GOLD_HEALTH=$(ch_query "SELECT count() FROM gold.pipeline_health")

echo "bronze.emails_batch:        $BRONZE_BATCH"
echo "bronze.emails_stream:       $BRONZE_STREAM"
echo "silver.emails (FINAL):      $SILVER_COUNT (distinct email_key=$SILVER_DISTINCT)"
echo "silver.emails_rejected:     $SILVER_REJECTED"
echo "gold.daily_email_volume:    $GOLD_DAILY"
echo "gold.product_satisfaction:  $GOLD_PROD"
echo "gold.email_type_breakdown:  $GOLD_TYPE"
echo "gold.thread_summary:        $GOLD_THREAD"
echo "gold.pipeline_health:       $GOLD_HEALTH"

echo ""
echo "=== 2. Silver Counts Per Source ==="
ch_query "SELECT _source, count() AS rows FROM silver.emails FINAL GROUP BY _source ORDER BY _source FORMAT PrettyCompact"

echo ""
echo "=== 3. Gold: product_satisfaction ==="
ch_query "SELECT * FROM gold.product_satisfaction FORMAT PrettyCompact"

echo ""
echo "=== 4. Gold: email_type_breakdown ==="
ch_query "SELECT * FROM gold.email_type_breakdown FORMAT PrettyCompact"

echo ""
echo "=== 5. Gold: pipeline_health ==="
ch_query "SELECT * FROM gold.pipeline_health ORDER BY layer, _source FORMAT PrettyCompact"

echo ""
echo "=== 6. Consistency Assertions ==="
if [ "$SILVER_COUNT" -eq 0 ]; then
  echo "FAIL: silver.emails is empty." >&2
  exit 1
fi
if [ "$SILVER_COUNT" -ne "$SILVER_DISTINCT" ]; then
  echo "FAIL: silver.emails row count ($SILVER_COUNT) != distinct email_key ($SILVER_DISTINCT)." >&2
  exit 1
fi
if [ "$BRONZE_BATCH" -eq 0 ] || [ "$BRONZE_STREAM" -eq 0 ]; then
  echo "FAIL: Both bronze.emails_batch ($BRONZE_BATCH) and bronze.emails_stream ($BRONZE_STREAM) must be non-zero." >&2
  exit 1
fi

GOLD_VOL_SUM=$(ch_query "SELECT sum(email_count) FROM gold.daily_email_volume")
if [ "$GOLD_VOL_SUM" -ne "$SILVER_COUNT" ]; then
  echo "FAIL: sum(gold.daily_email_volume.email_count)=$GOLD_VOL_SUM != silver.emails=$SILVER_COUNT" >&2
  exit 1
fi

echo "Running dbt test suite..."
docker exec medallion-airflow-scheduler dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

echo ""
echo "ALL VERIFICATION CHECKS PASSED."
