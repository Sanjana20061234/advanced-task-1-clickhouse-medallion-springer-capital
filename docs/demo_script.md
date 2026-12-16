# 5-Minute Screen-Recording Demo Script

**Target Duration:** ~5 minutes  
**Goal:** Walk through the running dual-ingestion ClickHouse Medallion pipeline (NiFi Stream + Airflow/dbt Batch), verify row counts and Gold analytics, prove idempotency, and demonstrate schema-contract rejection.

---

## Scene 1 — Stack & Apache NiFi Stream Flow (0:00 – 1:15)

1. **Terminal (PowerShell or Bash):**
   ```powershell
   docker compose ps
   ```
   Show all 7 containers healthy (`medallion-clickhouse`, `medallion-airflow-db`, `medallion-airflow-webserver`, `medallion-airflow-scheduler`, `medallion-nifi`, `medallion-replayer`, plus completed `medallion-airflow-init`).
2. **Browser — Apache NiFi UI (`https://localhost:8443/nifi`):**
   - Log in with `SINGLE_USER_CREDENTIALS_USERNAME` (`nifiadmin`) and password from `.env`.
   - Double-click the **Customer Care Emails Stream** process group.
   - Point out the automated flow built by `nifi/bootstrap_flow.py`:
     - `ListenHTTP_Emails` (`:8081/emails`) -> `EvaluateJsonPath_Fields` -> `RouteOnAttribute_RequiredFields`
     - Invalid/bad JSON routed to `PutFile_DeadLetter`
     - Valid events stamped in `UpdateAttribute_StreamMetadata` (`_source='stream'`, `_event_id`, `_ingested_at`), formatted by `AttributesToJSON_Row`, batched in `MergeContent_Batch50_5s` (50 events or 5s), and inserted into ClickHouse via `InvokeHTTP_ClickHouseInsert` with `RetryFlowFile_ClickHouse` backoff.

---

## Scene 2 — Airflow Batch DAG & dbt Medallion (1:15 – 2:30)

1. **Browser — Airflow UI (`http://localhost:8080`):**
   - Log in with `admin` and `_AIRFLOW_WWW_USER_PASSWORD` from `.env`.
   - Open DAG **`batch_customer_care_to_clickhouse`** -> Grid view -> show all 9 tasks green:
     `check_manifest -> read_csv -> validate_contract -> load_bronze_batch -> dbt_run_silver -> dbt_test_silver -> dbt_run_gold -> dbt_test_gold -> row_count_report`
   - Mention the scheduled **`dbt_medallion_refresh`** DAG (`*/5 * * * *`) that continuously refreshes Silver and Gold as stream events land.

---

## Scene 3 — ClickHouse Medallion Counts & Gold Query (2:30 – 3:30)

1. **Terminal — Run verification script:**
   - PowerShell: `.\scripts\verify.ps1`
   - Bash: `bash scripts/verify.sh`
   - Highlight:
     - `bronze.emails_batch = 1,807` (first 80%)
     - `bronze.emails_stream = 452` (last 20%)
     - `silver.emails (FINAL) = 2,259` (`distinct email_key = 2,259`)
     - `silver.emails_rejected = 0`
     - All dbt tests pass.
2. **Run a ClickHouse-specific analytics query (`sql/examples.sql`):**
   ```powershell
   Get-Content sql/examples.sql -Raw | docker exec -i medallion-clickhouse clickhouse-client --user ch_admin --password "<PASS>" --multiquery
   ```
   Point out `arrayJoin`, `quantiles(0.1, 0.5, 0.9)`, and `toStartOfInterval` across the 5 canonical products.

---

## Scene 4 — Idempotency Proof (3:30 – 4:15)

1. Re-trigger the batch DAG and replay the stream in `--all-to-both` (`DEMO_MODE`) or repeat the stream:
   ```powershell
   docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse
   docker exec medallion-replayer python /app/replay.py --rate 100
   Start-Sleep -Seconds 8
   docker exec medallion-airflow-scheduler dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
   .\scripts\verify.ps1
   ```
   Point out:
   - `bronze.emails_batch` remains **1,807** (delete-by-`_batch_id` before insert).
   - `bronze.emails_stream` increments from replayed events (`904`), **AND** `silver.emails FINAL` stays **exactly 2,259** (deduplicated on `email_key`).

---

## Scene 5 — Negative Test: Bad-CSV Rejection (4:15 – 5:00)

1. Trigger the batch DAG with a bad CSV fixture:
   ```powershell
   docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse --conf '{\"csv_filename\": \"/opt/airflow/project/tests/data/bad_invalid_status.csv\"}'
   ```
   (Or run `python scripts/test_negative.py` to test all 8 fixtures.)
2. Show in Airflow UI (or terminal output):
   - `read_csv` succeeds, **`validate_contract` fails fast (`retries=0`, `AirflowFailException`)**, and `load_bronze_batch` is `upstream_failed`.
   - ClickHouse `bronze.emails_batch` and `silver.emails` remain completely untouched.
