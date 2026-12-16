# ClickHouse Medallion ELT Pipeline — Customer Care Emails (`advanced-task-1-clickhouse-medallion-springer-capital`)

Dual-ingestion **ELT** Medallion Lakehouse (**Bronze -> Silver -> Gold**) built on **ClickHouse**, **Apache NiFi**, **Apache Airflow**, and **dbt-core + dbt-clickhouse**.

- **Stream pipeline (real-time):** Python Replayer -> **Apache NiFi 2.12.0** (`ListenHTTP` -> validation -> metadata enrichment -> `MergeContent` -> `InvokeHTTP`) -> `bronze.emails_stream`
- **Batch pipeline:** **Apache Airflow 2.10.5** (`batch_customer_care_to_clickhouse`) -> schema contract gate -> `bronze.emails_batch` -> **dbt** Silver + Gold models & tests
- **Continuous Medallion refresh:** Scheduled Airflow DAG (`dbt_medallion_refresh`, every 5 minutes) picks up streamed rows into Silver and Gold.

---

## Architecture

See [docs/architecture.md](docs/architecture.md) for full details.

```mermaid
flowchart LR
    CSV["data/customer_care_emails.csv (2,259 rows, 13 cols)"]
    CSV -->|"First 80% (1,807 rows)"| AF["Airflow Batch DAG<br/>validate_contract -> load_bronze_batch"]
    CSV -->|"Last 20% (452 rows)"| REP["Python Replayer<br/>POST JSON + event_time=now()"]
    REP -->|"HTTP :8081/emails"| NIFI["Apache NiFi 2.12.0<br/>Validate -> Enrich -> MergeContent -> InvokeHTTP"]
    NIFI -->|"Bad JSON / >3 retries"| DLQ["./nifi/dead_letter/"]
    AF -->|"clickhouse-connect"| BRB[("bronze.emails_batch<br/>(raw String cols)")]
    NIFI -->|"INSERT JSONEachRow"| BRS[("bronze.emails_stream<br/>(raw String cols)")]
    BRB -->|"dbt SQL UNION ALL"| SLV[("silver.emails<br/>ReplacingMergeTree")]
    BRS -->|"dbt SQL UNION ALL"| SLV
    BRB -.->|"Invalid records"| REJ[("silver.emails_rejected")]
    BRS -.->|"Invalid records"| REJ
    SLV -->|"dbt SQL + FINAL"| GOLD[("gold.* (5 business marts)")]
```

---

## Why ELT (Instead of ETL)?

1. **Zero data loss & full lineage:** Both NiFi and Airflow land all 13 business columns as raw `String` values into `bronze.emails_batch` and `bronze.emails_stream` without altering business content (only appending ingestion metadata `_source`, `_ingested_at`, `_batch_id` / `_event_id`).
2. **Single transformation engine (SQL in ClickHouse):** All 5 data-cleaning rules (mojibake repair, 6-format UTC timestamp parsing, Python-list parsing, product canonicalization, SHA-256 `email_key` deduplication) live once in dbt SQL ([`_stg_bronze_emails.sql`](dbt/models/silver/_stg_bronze_emails.sql)) rather than being duplicated in Python and NiFi.
3. **Reprocessability:** If a Silver rule changes, you re-run `dbt run` against immutable Bronze tables without re-ingesting from external sources.

---

## Data Source & Stream Replay Explanation

- **Dataset:** [`rtweera/customer_care_emails`](https://huggingface.co/datasets/rtweera/customer_care_emails) (GPL-3.0, synthetic customer-care email threads, **2,259 rows**, **13 columns**, saved at `data/customer_care_emails.csv`, SHA-256 `5d56efd79e36d59699679abf55e85aa6ebcb75c870dc9b4920690c470d9eb963`).
- **Batch vs. Stream split (`STREAM_FRACTION=0.2`):** Both pipelines sort the CSV deterministically by UTC timestamp. The batch DAG loads the **first 80% (1,807 rows)** and the Python replayer streams the **last 20% (452 rows)** as live JSON HTTP events.
- **Stream Replay Note:** The stream source is a **live replay of the same public dataset** (not an external SaaS webhook). `replayer/replay.py` posts one JSON event at a time (default `5 events/s`, configurable via `REPLAY_RATE_EPS` / `--rate` and `REPLAY_MAX_EVENTS` / `--max-events`) to NiFi's `ListenHTTP` endpoint and stamps `event_time = now()` in UTC so it behaves like a real-time event feed.
- **Full-Dataset Idempotency Mode (`DEMO_MODE` / `--all-to-both`):** Setting `DEMO_MODE=true` (or passing `--all-to-both` to `replay.py`) sends all 2,259 rows through both pipelines so Silver cross-source deduplication on `email_key` can be verified directly.

---

## Prerequisites & RAM Needs

- **OS / Runtime:** Windows 10/11 with Docker Desktop (WSL2 backend) or Linux/macOS with Docker Engine 24+ and Docker Compose v2.
- **Python 3.10+** on host (for `scripts/generate_env.py`, `nifi/bootstrap_flow.py`, `tests/make_bad_csvs.py`, `scripts/test_negative.py` — requires `requests` on host for `bootstrap_flow.py`).
- **RAM Requirement:** Allocate at least **6 GB RAM** (8 GB recommended) to Docker Desktop / WSL2:
  - Apache NiFi JVM heap is configured via `NIFI_JVM_HEAP_INIT=1g` and `NIFI_JVM_HEAP_MAX=2g` (~2.5 GB container footprint).
  - ClickHouse + Airflow (Webserver + Scheduler + Postgres) + Replayer use ~2.5–3.5 GB combined.
- **Default Host Ports:** `8080` (Airflow UI), `8123` (ClickHouse HTTP), `9000` (ClickHouse Native), `8443` (NiFi HTTPS UI), `8081` (NiFi ListenHTTP). All ports are configurable in `.env`.

---

## Setup

### 1. Generate `.env` with random passwords (never commit `.env`)

PowerShell:
```powershell
python scripts/generate_env.py
```

Bash:
```bash
python3 scripts/generate_env.py
```

### 2. Verify dataset file

Ensure `data/customer_care_emails.csv` exists (2,259 rows, 13 columns). If you ever need to re-download it:

PowerShell:
```powershell
Invoke-WebRequest -Uri "https://huggingface.co/datasets/rtweera/customer_care_emails/resolve/main/dataset.csv" -OutFile "data/customer_care_emails.csv"
```

Bash:
```bash
curl -L -o data/customer_care_emails.csv "https://huggingface.co/datasets/rtweera/customer_care_emails/resolve/main/dataset.csv"
```

### 3. Generate negative test fixtures

PowerShell / Bash:
```bash
python tests/make_bad_csvs.py
```

---

## Running the Pipelines

### One-Command Full Demo

Builds and starts all containers, bootstraps the NiFi flow, runs the Airflow batch DAG, replays the 20% stream split, runs dbt Silver + Gold models and tests, and executes verification assertions.

PowerShell:
```powershell
.\scripts\demo.ps1
```

Bash / Make:
```bash
make demo
# or
bash scripts/demo.sh
```

### Step-by-Step Manual Execution

1. **Start stack:**
   ```powershell
   docker compose up -d --build
   docker compose ps
   ```
2. **Bootstrap NiFi stream flow (idempotent):**
   ```powershell
   python nifi/bootstrap_flow.py
   ```
   *(Fallback manual UI import: open `https://localhost:8443/nifi`, log in with `.env` `SINGLE_USER_CREDENTIALS_USERNAME`/`PASSWORD`, drag a Process Group onto the canvas, click Upload Flow Definition, and select `nifi/flow/customer_care_stream_flow.json`, then configure `InvokeHTTP_ClickHouseInsert` password and start the group.)*
3. **Trigger Batch DAG:**
   ```powershell
   docker exec medallion-airflow-scheduler airflow dags trigger batch_customer_care_to_clickhouse
   ```
4. **Run Stream Replayer (20% split at 5 events/sec, or `--max-events N`):**
   ```powershell
   docker exec medallion-replayer python /app/replay.py --rate 5
   # Full dataset to both pipelines (idempotency mode):
   # docker exec medallion-replayer python /app/replay.py --rate 50 --all-to-both
   ```
5. **Run / Schedule dbt Medallion Refresh:**
   The `dbt_medallion_refresh` DAG runs automatically every 5 minutes (`*/5 * * * *`).
   - Trigger manually:
     ```powershell
     docker exec medallion-airflow-scheduler airflow dags trigger dbt_medallion_refresh
     ```
   - Pause / Unpause:
     ```powershell
     docker exec medallion-airflow-scheduler airflow dags pause dbt_medallion_refresh
     docker exec medallion-airflow-scheduler airflow dags unpause dbt_medallion_refresh
     ```
6. **Verify everything:**
   - PowerShell: `.\scripts\verify.ps1`
   - Bash: `bash scripts/verify.sh`

---

## Inspecting Each Layer in ClickHouse

PowerShell (load `.env` password into `$chPass` first):
```powershell
$chPass = ((Get-Content .env | Where-Object { $_ -match '^CLICKHOUSE_PASSWORD=' }) -split '=',2)[1]

# Bronze counts
docker exec medallion-clickhouse clickhouse-client --user ch_admin --password $chPass --query "SELECT 'batch' AS src, count() FROM bronze.emails_batch UNION ALL SELECT 'stream', count() FROM bronze.emails_stream FORMAT PrettyCompact"

# Silver cleaned & deduplicated count
docker exec medallion-clickhouse clickhouse-client --user ch_admin --password $chPass --query "SELECT _source, count(), uniqExact(email_key) FROM silver.emails FINAL GROUP BY _source FORMAT PrettyCompact"

# Gold marts
docker exec medallion-clickhouse clickhouse-client --user ch_admin --password $chPass --query "SELECT * FROM gold.product_satisfaction FORMAT PrettyCompact"
docker exec medallion-clickhouse clickhouse-client --user ch_admin --password $chPass --query "SELECT * FROM gold.pipeline_health ORDER BY layer, _source FORMAT PrettyCompact"

# ClickHouse-specific analytics (quantiles, arrayJoin, toStartOfInterval)
Get-Content sql/examples.sql -Raw | docker exec -i medallion-clickhouse clickhouse-client --user ch_admin --password $chPass --multiquery --format PrettyCompact
```

Bash:
```bash
source .env
docker exec medallion-clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "SELECT * FROM gold.pipeline_health ORDER BY layer, _source FORMAT PrettyCompact"
docker exec -i medallion-clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery --format PrettyCompact < sql/examples.sql
```

---

## Idempotency Proof

- **Batch idempotency:** `load_bronze_batch` computes a deterministic `_batch_id` from the CSV SHA-256 + split config and runs `ALTER TABLE bronze.emails_batch DELETE WHERE _batch_id = %(batch_id)s SETTINGS mutations_sync = 1` before inserting. Re-running `batch_customer_care_to_clickhouse` keeps `bronze.emails_batch` at **1,807** rows.
- **Stream idempotency:** Replaying all 452 stream rows a second time appends to append-only `bronze.emails_stream` (`452 -> 904` rows), while Silver (`ReplacingMergeTree(_ingested_at)` + `LIMIT 1 BY email_key`) deduplicates on `email_key` so `silver.emails FINAL` stays **2,259** rows (`batch=1807`, `stream=452`) and all Gold marts remain identical.

---

## Negative Tests

`tests/make_bad_csvs.py` generates 8 invalid CSV fixtures in `tests/data/`:
1. `bad_header_renamed.csv` (`subject` -> `subject_x`)
2. `bad_missing_column.csv` (`thread_id` removed)
3. `bad_customer_satisfaction.csv` (`not_a_number`)
4. `bad_empty_non_nullable.csv` (`sender = "   "`)
5. `bad_invalid_status.csv` (`email_status = "pending"`)
6. `bad_invalid_timestamp.csv` (`invalid_timestamp_2023`)
7. `bad_malformed_list.csv` (`email_types = "['inquiry'"`)
8. `bad_duplicate_key.csv` (duplicate row 0 appended)

Run all 8 automated negative tests:
```powershell
python scripts/test_negative.py
```
Every fixture passes `read_csv`, fails fast at `validate_contract` (`retries=0`, `AirflowFailException`), marks `load_bronze_batch` and downstream dbt tasks `upstream_failed`, and leaves ClickHouse untouched.

---

## Data Issues Found (Handled in Silver SQL)

1. **Repeating `thread_id` (671 threads across 2,259 emails):** `thread_id` is not unique. Silver builds deterministic `email_key = SHA-256(thread_id|utc_timestamp_iso|sender|md5(cleaned_body))`; all 2,259 keys are 100% unique.
2. **6 Timestamp Formats:** `+00:00` with/without ms, `Z` with/without ms, and naive strings with/without ms. Parsed via `parseDateTime64BestEffortOrNull(trimBoth(timestamp), 3, 'UTC')` into `DateTime64(3, 'UTC')`.
3. **Python-list Strings:** `email_types` and `product_types` arrive as strings like `"['inquiry']"`. Converted to `Array(String)` purely in ClickHouse SQL (`isValidJSON` + `JSONExtract`).
4. **Product Casing Variants (10 variants -> 5 canonical names, 3,562 total items):** Normalized case-insensitively in SQL to `API Development`, `API Monitoring`, `Cloud Management`, `IAM Service`, `Mercury Language`.
5. **Mojibake Sequences:** 3 rows contain `â€™` in `message_body`; replaced with `’` (alongside `â€œ`, `â€ `, `â€”` guards) in Silver SQL.

---

## Design Decisions & Trade-offs

- **`ReplacingMergeTree` eventual deduplication & `FINAL`:** ClickHouse `ReplacingMergeTree(_ingested_at)` deduplicates asynchronously during background part merges, not immediately on `INSERT`. To guarantee deterministic counts at query time without waiting for merges, `silver.emails` uses `LIMIT 1 BY email_key` during build AND every Gold mart and verification query reads `silver.emails FINAL`. Trade-off: `FINAL` adds slight merge-on-read CPU overhead, which is negligible at thousands-to-millions of email rows and prevents phantom duplicates.
- **NiFi `MergeContent` batching (50 events or 5s):** Instead of executing 452 individual HTTP INSERTs to ClickHouse (which creates hundreds of tiny ClickHouse parts and risks `Too many parts` errors), `MergeContent` batches up to 50 JSON lines or flushes every 5 seconds into a single `INSERT INTO bronze.emails_stream FORMAT JSONEachRow` call. Trade-off: up to 5s micro-batch latency in exchange for high throughput and healthy ClickHouse part counts.
- **Isolated `/opt/dbt-venv` in `Dockerfile.airflow`:** Installing `dbt-core==1.12.7` + `dbt-clickhouse==1.10.3` in `/opt/dbt-venv` (symlinked to `/usr/local/bin/dbt`) avoids `pydantic`/`protobuf` dependency clashes with `apache/airflow:2.10.5-python3.11`, while keeping `clickhouse-connect`, `pandas`, and `PyYAML` directly in Airflow's Python environment.

---

## Results I Checked

All checks below were executed directly against the running Docker Compose stack in this environment:

### Verification Output (`.\scripts\verify.ps1` + `dbt source freshness`)
```text
=== 1. Medallion Layer Counts ===
bronze.emails_batch:        1807
bronze.emails_stream:       452
silver.emails (FINAL):      2259 (distinct email_key=2259)
silver.emails_rejected:     0
gold.daily_email_volume:    25
gold.product_satisfaction:  5
gold.email_type_breakdown:  4
gold.thread_summary:        671
gold.pipeline_health:       6

=== 2. Silver Counts Per Source ===
   ┌─_source─┬─rows─┐
1. │ batch   │ 1807 │
2. │ stream  │  452 │
   └─────────┴──────┘

=== 3. Gold: product_satisfaction ===
   ┌─product──────────┬─email_count─┬─unique_threads─┬─avg_customer_satisfaction─┬─min_customer_satisfaction─┬─max_customer_satisfaction─┬─completed_count─┬─ongoing_count─┐
1. │ API Development  │         694 │            212 │                    0.0091 │                   -0.9284 │                    0.9991 │             390 │           304 │
2. │ API Monitoring   │         626 │            201 │                    0.0435 │                   -0.9134 │                    0.9866 │             358 │           268 │
3. │ Cloud Management │         790 │            237 │                    0.0242 │                     -0.98 │                    0.9991 │             499 │           291 │
4. │ IAM Service      │         789 │            233 │                    0.0232 │                   -0.9937 │                     0.999 │             490 │           299 │
5. │ Mercury Language │         663 │            204 │                    0.0293 │                   -0.9954 │                    0.9991 │             372 │           291 │
   └──────────────────┴─────────────┴────────────────┴───────────────────────────┴───────────────────────────┴───────────────────────────┴─────────────────┴───────────────┘

=== 4. Gold: email_type_breakdown ===
   ┌─email_type───┬─email_count─┬─pct_of_total─┬─avg_customer_satisfaction─┬─high_criticality_count─┐
1. │ inquiry      │         608 │        26.91 │                    0.1028 │                     98 │
2. │ issue        │        1444 │        63.92 │                    0.0112 │                    801 │
3. │ other matter │           2 │         0.09 │                    0.6722 │                      0 │
4. │ suggestion   │         205 │         9.07 │                     0.048 │                     35 │
   └──────────────┴─────────────┴──────────────┴───────────────────────────┴────────────────────────┘

Done. PASS=40 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=40
ALL VERIFICATION CHECKS PASSED.

1 of 1 PASS freshness of bronze.emails_stream .................................. [PASS in 0.03s]
```

### NiFi Stream Flow (`python nifi/bootstrap_flow.py`)
```text
[nifi] Processor states: {
  "ListenHTTP_Emails": "Running",
  "InvokeHTTP_ClickHouseInsert": "Running",
  "PutFile_DeadLetter": "Running",
  "RouteOnAttribute_RequiredFields": "Running",
  "MergeContent_Batch50_5s": "Running",
  "UpdateAttribute_StreamMetadata": "Running",
  "AttributesToJSON_Row": "Running",
  "EvaluateJsonPath_Fields": "Running",
  "RetryFlowFile_ClickHouse": "Running"
}
[nifi] Bootstrap complete and all processors are VALID and RUNNING.
```

### Idempotency Re-Run & Negative Tests
- **Idempotency re-run:** Re-triggered `batch_customer_care_to_clickhouse` and replayed all 452 stream events -> `bronze.emails_batch=1807`, `bronze.emails_stream=904`, `silver.emails (FINAL)=2259 (distinct email_key=2259)`, `40/40` dbt tests passed.
- **Negative tests (`python scripts/test_negative.py`):** All 8 bad CSVs (`bad_header_renamed`, `bad_missing_column`, `bad_customer_satisfaction`, `bad_empty_non_nullable`, `bad_invalid_status`, `bad_invalid_timestamp`, `bad_malformed_list`, `bad_duplicate_key`) stopped at `validate_contract` (`failed`), `load_bronze_batch` stayed `upstream_failed`, and ClickHouse remained untouched (`bronze.emails_batch=1807`, `silver.emails=2259`).

---

## Troubleshooting

- **Ports `8080`, `8123`, `9000`, `8443`, or `8081` already in use:** Stop conflicting containers (`docker ps`, `docker stop <container>`) or override `AIRFLOW_PORT`, `CLICKHOUSE_HTTP_PORT`, `CLICKHOUSE_NATIVE_PORT`, `NIFI_WEB_HTTPS_PORT`, or `NIFI_LISTEN_HTTP_PORT` in `.env` before `docker compose up -d`.
- **NiFi crashes / OutOfMemoryError:** Increase Docker Desktop / WSL2 memory limit to at least 6 GB in `.wslconfig` (`memory=6GB`), or adjust `NIFI_JVM_HEAP_INIT` / `NIFI_JVM_HEAP_MAX` in `.env`.
- **NiFi login fails or `Invalid host header`:** Use `SINGLE_USER_CREDENTIALS_USERNAME` and `SINGLE_USER_CREDENTIALS_PASSWORD` from `.env` (password must be >= 12 characters). Ensure `NIFI_WEB_PROXY_HOST` includes the host port you open in your browser.
- **Airflow UI task logs show `403 Forbidden`:** Verify `AIRFLOW_WEBSERVER_SECRET_KEY` in `.env` is identical across `airflow-webserver` and `airflow-scheduler` (never left empty or changed mid-run without restarting both containers).
- **dbt connection error to ClickHouse:** Confirm `medallion-clickhouse` is healthy (`docker compose ps`) and `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` in `.env` match what ClickHouse initialized on first volume creation (if `.env` changed after first start, run `docker compose down -v` to reinitialize).

---

## Stopping and Resetting

Stop containers while keeping database volumes:
```powershell
docker compose down
```

Stop containers AND wipe all persistent volumes (`clickhouse-data`, `postgres-airflow-data`, `nifi-*`):
```powershell
docker compose down -v
```
