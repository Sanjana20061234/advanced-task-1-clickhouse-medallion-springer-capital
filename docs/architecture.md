# Architecture — ClickHouse Medallion ELT Pipeline

## Overview

This project implements a dual-source **ELT (Extract, Load, Transform)** Medallion Lakehouse on **ClickHouse** using:
- **Batch Pipeline**: **Apache Airflow 2.10.5** (`batch_customer_care_to_clickhouse`) validates the CSV against `schema_contract.yaml`, loads raw string records into `bronze.emails_batch`, and invokes **dbt-core + dbt-clickhouse** to build and test Silver and Gold layers.
- **Stream Pipeline**: A Python **Replayer** container simulates real-time traffic by replaying the last 20% of the timestamp-ordered `rtweera/customer_care_emails` dataset (`STREAM_FRACTION=0.2`) as JSON events with `event_time = now()` into **Apache NiFi 2.12.0**, which enriches metadata and batches inserts into `bronze.emails_stream`.
- **Continuous Refresh**: A second Airflow DAG (`dbt_medallion_refresh`) runs every 5 minutes to pick up newly streamed records into Silver and Gold.

## System Diagram

```mermaid
flowchart LR
    CSV["data/customer_care_emails.csv<br/>(2,259 rows, 13 cols)"]

    subgraph Batch["Batch Ingestion (First 80% / 1,807 rows)"]
        AF["Apache Airflow<br/>validate_contract -> load_bronze_batch"]
    end

    subgraph Stream["Stream Replay (Last 20% / 452 rows)"]
        REP["Python Replayer<br/>POST JSON + event_time"]
        NIFI_IN["NiFi ListenHTTP (:8081/emails)<br/>EvaluateJsonPath + RouteOnAttribute"]
        NIFI_DLQ["NiFi PutFile<br/>./nifi/dead_letter/"]
        NIFI_OUT["NiFi UpdateAttribute + AttributesToJSON<br/>-> MergeContent (50 events / 5s)<br/>-> InvokeHTTP (JSONEachRow)"]
    end

    subgraph CH["ClickHouse Medallion (Pure SQL via dbt)"]
        BR_B[("bronze.emails_batch<br/>MergeTree (raw strings)")]
        BR_S[("bronze.emails_stream<br/>MergeTree (raw strings)")]
        SLV[("silver.emails<br/>ReplacingMergeTree(_ingested_at)<br/>Cleaned, Conformed, Deduped")]
        SLV_REJ[("silver.emails_rejected<br/>Quarantine + reject_reason")]
        G_VOL[("gold.daily_email_volume")]
        G_PROD[("gold.product_satisfaction")]
        G_TYPE[("gold.email_type_breakdown")]
        G_THR[("gold.thread_summary")]
        G_HLT[("gold.pipeline_health")]
    end

    CSV -->|"First 80% by timestamp"| AF
    CSV -->|"Last 20% by timestamp"| REP
    AF -->|"clickhouse-connect"| BR_B
    REP -->|"HTTP POST JSON"| NIFI_IN
    NIFI_IN -->|"Valid JSON + required fields"| NIFI_OUT
    NIFI_IN -->|"Malformed / missing fields"| NIFI_DLQ
    NIFI_OUT -->|"HTTP INSERT JSONEachRow"| BR_S
    NIFI_OUT -.->|"RetryFlowFile > 3 failures"| NIFI_DLQ

    BR_B -->|"dbt SQL (UNION ALL)"| SLV
    BR_S -->|"dbt SQL (UNION ALL)"| SLV
    BR_B -->|"Invalid rows"| SLV_REJ
    BR_S -->|"Invalid rows"| SLV_REJ

    SLV --> G_VOL
    SLV --> G_PROD
    SLV --> G_TYPE
    SLV --> G_THR
    BR_B --> G_HLT
    BR_S --> G_HLT
    SLV --> G_HLT
    SLV_REJ --> G_HLT
    G_VOL --> G_HLT
```

## Layer Responsibilities

1. **Bronze (`bronze.emails_batch`, `bronze.emails_stream`)**
   - Append-only `MergeTree` tables holding all 13 business columns as `String` **exactly as received** (no cleaning or type coercion), plus ingestion metadata (`_source`, `_ingested_at`, `_batch_id` / `_event_id`, `_file_name` / `event_time`).
2. **Silver (`silver.emails`, `silver.emails_rejected`)**
   - Built strictly in ClickHouse SQL via dbt (`_stg_bronze_emails` -> `emails` & `emails_rejected`).
   - Fixes all 5 known dataset issues: mojibake repair, 6-format UTC timestamp parsing (`DateTime64(3, 'UTC')`), Python-list string parsing to `Array(String)`, canonical product casing normalization, and deterministic SHA-256 `email_key` deduplication (`ReplacingMergeTree(_ingested_at)` + `LIMIT 1 BY email_key`).
   - Quarantines failing records in `silver.emails_rejected` with explicit `reject_reason`.
3. **Gold (`gold.*`)**
   - Five analytical marts querying `silver.emails FINAL`: `daily_email_volume`, `product_satisfaction`, `email_type_breakdown`, `thread_summary`, and `pipeline_health`.
