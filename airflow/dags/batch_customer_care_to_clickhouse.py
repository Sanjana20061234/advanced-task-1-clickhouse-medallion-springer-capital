"""Batch ELT DAG: validates CSV against schema_contract.yaml, loads raw rows
into bronze.emails_batch in ClickHouse, and runs dbt Silver + Gold models/tests.
"""

import ast
import hashlib
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import clickhouse_connect
import dateutil.parser
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)

BASE_DIR = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
PROJECT_DIR = Path(os.getenv("PROJECT_DIR", "/opt/airflow/project"))
TEMP_DIR = Path(os.getenv("TEMP_DIR", "/opt/airflow/temp"))
DBT_DIR = Path(os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt"))
TEMP_DIR.mkdir(parents=True, exist_ok=True)

MANIFEST_PATH = PROJECT_DIR / "manifest.yaml"
SCHEMA_PATH = PROJECT_DIR / "schema_contract.yaml"
DEFAULT_CSV_PATH = PROJECT_DIR / "data" / "customer_care_emails.csv"

PRODUCT_CANONICAL = {
    "api development": "API Development",
    "api monitoring": "API Monitoring",
    "cloud management": "Cloud Management",
    "iam service": "IAM Service",
    "mercury language": "Mercury Language",
}


def clean_text_for_key(text: Any) -> str:
    """Repair known mojibake solely to compute deterministic validation email_key."""
    if not isinstance(text, str):
        return ""
    return (
        text.replace("â€™", "’")
        .replace("â€œ", "“")
        .replace("â€ ", "”")
        .replace("â€”", "—")
    )


def parse_utc_timestamp(val: str) -> datetime:
    """Parse 6 supported timestamp formats (+00:00, Z, ms, naive) into UTC datetime."""
    if not isinstance(val, str) or not val.strip():
        raise ValueError("Timestamp is empty or not a string")
    val_clean = val.strip()
    try:
        if val_clean.endswith("Z"):
            return datetime.fromisoformat(val_clean[:-1] + "+00:00").astimezone(timezone.utc)
        ts = datetime.fromisoformat(val_clean)
        return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
    except Exception:
        ts = dateutil.parser.parse(val_clean)
        return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def resolve_csv_path(user_filename: str) -> Path:
    """Safely resolve CSV input path within permitted project directories."""
    candidate = Path(user_filename)
    if not candidate.is_absolute():
        search_paths = [
            PROJECT_DIR / candidate,
            PROJECT_DIR / "data" / candidate.name,
            PROJECT_DIR / "tests" / "data" / candidate.name,
            BASE_DIR / candidate,
        ]
        resolved = next((p.resolve() for p in search_paths if p.exists()), (PROJECT_DIR / candidate).resolve())
    else:
        resolved = candidate.resolve()

    allowed_roots = [BASE_DIR.resolve(), PROJECT_DIR.resolve(), Path("/opt/airflow").resolve()]
    if not any(str(resolved).startswith(str(root)) for root in allowed_roots):
        raise AirflowFailException(f"Forbidden path outside permitted directories: {user_filename}")
    if not resolved.exists() or not resolved.is_file():
        raise AirflowFailException(f"CSV file not found: {resolved}")
    return resolved


def get_clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "ch_admin"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database="bronze",
    )


@dag(
    dag_id="batch_customer_care_to_clickhouse",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "clickhouse", "batch", "elt", "dbt"],
)
def batch_customer_care_pipeline():

    @task(task_id="check_manifest", retries=0)
    def check_manifest(dag_run=None) -> Dict[str, Any]:
        if not MANIFEST_PATH.exists():
            raise AirflowFailException(f"Missing manifest.yaml at {MANIFEST_PATH}")
        if not SCHEMA_PATH.exists():
            raise AirflowFailException(f"Missing schema_contract.yaml at {SCHEMA_PATH}")

        with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
            manifest = yaml.safe_load(f)

        custom_csv = None
        if dag_run and getattr(dag_run, "conf", None):
            custom_csv = dag_run.conf.get("csv_filename")

        csv_path = resolve_csv_path(custom_csv) if custom_csv else DEFAULT_CSV_PATH.resolve()
        is_custom_csv = bool(custom_csv and Path(csv_path) != DEFAULT_CSV_PATH.resolve())

        file_sha256 = hashlib.sha256(csv_path.read_bytes()).hexdigest()
        if not is_custom_csv:
            expected_checksum = manifest.get("csv_checksum")
            if expected_checksum and file_sha256 != expected_checksum:
                raise AirflowFailException(
                    f"Manifest checksum mismatch for {csv_path.name}: expected {expected_checksum}, got {file_sha256}"
                )

        log.info("Manifest check passed (csv=%s, custom=%s, sha256=%s)", csv_path, is_custom_csv, file_sha256[:12])
        return {
            "csv_path": str(csv_path),
            "is_custom_csv": is_custom_csv,
            "file_sha256": file_sha256,
            "expected_row_count": manifest.get("source_row_count"),
        }

    @task(task_id="read_csv")
    def read_csv(manifest_meta: Dict[str, Any], dag_run=None) -> Dict[str, Any]:
        run_id = getattr(dag_run, "run_id", "manual_run")
        safe_run_id = "".join(c if c.isalnum() else "_" for c in str(run_id))
        csv_path = Path(manifest_meta["csv_path"])

        # Read strictly as strings to preserve raw business values (ELT: no transformation before Bronze)
        df_raw = pd.read_csv(csv_path, dtype=str, keep_default_na=False, encoding="utf-8")
        row_count = len(df_raw)
        log.info("Read %d raw rows and %d columns from %s", row_count, len(df_raw.columns), csv_path.name)

        raw_output_path = TEMP_DIR / f"raw_{safe_run_id}.parquet"
        pq.write_table(pa.Table.from_pandas(df_raw, preserve_index=False), raw_output_path)

        return {
            "raw_path": str(raw_output_path),
            "row_count": row_count,
            "columns": list(df_raw.columns),
            "source_csv": str(csv_path),
            "file_sha256": manifest_meta["file_sha256"],
            "is_custom_csv": manifest_meta["is_custom_csv"],
        }

    @task(task_id="validate_contract", retries=0)
    def validate_contract(raw_meta: Dict[str, Any]) -> Dict[str, Any]:
        raw_path = Path(raw_meta["raw_path"])
        if not raw_path.exists():
            raise AirflowFailException(f"Intermediate raw parquet not found: {raw_path}")

        df_raw = pq.read_table(raw_path).to_pandas()
        with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
            contract = yaml.safe_load(f)

        expected_columns = contract.get("expected_columns", [])
        actual_columns = list(df_raw.columns)

        missing = [c for c in expected_columns if c not in actual_columns]
        extra = [c for c in actual_columns if c not in expected_columns]
        if missing or extra:
            raise AirflowFailException(f"Schema contract violation: missing={missing}, extra={extra}")

        if actual_columns != expected_columns:
            raise AirflowFailException(
                f"Schema contract violation: Column order mismatch. Expected {expected_columns}, got {actual_columns}"
            )

        errors = []
        candidate_keys = set()
        valid_ratings = {"very low", "low", "medium", "high", "very high"}
        allowed_email_types = {"inquiry", "issue", "suggestion", "other matter"}

        for i, row in df_raw.iterrows():
            for col in expected_columns:
                val = row[col]
                if val is None or val == "" or str(val).strip() == "":
                    errors.append(f"Row {i}: column '{col}' is empty or whitespace-only")

            if row["email_status"] not in ("ongoing", "completed"):
                errors.append(f"Row {i}: invalid email_status '{row['email_status']}'")

            if row["email_criticality"] not in ("low", "medium", "high"):
                errors.append(f"Row {i}: invalid email_criticality '{row['email_criticality']}'")

            if row["agent_effectivity"] not in valid_ratings:
                errors.append(f"Row {i}: invalid agent_effectivity '{row['agent_effectivity']}'")
            if row["agent_efficiency"] not in valid_ratings:
                errors.append(f"Row {i}: invalid agent_efficiency '{row['agent_efficiency']}'")

            try:
                cs = float(row["customer_satisfaction"])
                if not (-1.0 <= cs <= 1.0):
                    errors.append(f"Row {i}: customer_satisfaction out of range [-1.0, 1.0]: {cs}")
            except (ValueError, TypeError):
                errors.append(f"Row {i}: customer_satisfaction contains non-numeric value: '{row['customer_satisfaction']}'")

            try:
                etypes = ast.literal_eval(row["email_types"])
                if not isinstance(etypes, list) or not all(isinstance(t, str) for t in etypes):
                    errors.append(f"Row {i}: email_types is not a valid list of strings: '{row['email_types']}'")
                else:
                    for t in etypes:
                        if t not in allowed_email_types:
                            errors.append(f"Row {i}: invalid email_type item '{t}'")
            except Exception as e:
                errors.append(f"Row {i}: malformed email_types python list: {e}")

            try:
                prods = ast.literal_eval(row["product_types"])
                if not isinstance(prods, list) or not all(isinstance(p, str) for p in prods):
                    errors.append(f"Row {i}: product_types is not a valid list of strings: '{row['product_types']}'")
                else:
                    for p in prods:
                        if p.strip().lower() not in PRODUCT_CANONICAL:
                            errors.append(f"Row {i}: invalid product_type item '{p}'")
            except Exception as e:
                errors.append(f"Row {i}: malformed product_types python list: {e}")

            ts_iso = ""
            try:
                ts = parse_utc_timestamp(row["timestamp"])
                ts_iso = ts.isoformat()
            except Exception as e:
                errors.append(f"Row {i}: timestamp parsing failed: {e}")

            if ts_iso:
                body = clean_text_for_key(row["message_body"])
                body_md5 = hashlib.md5(body.encode("utf-8")).hexdigest()
                key_raw = f"{row['thread_id']}|{ts_iso}|{row['sender']}|{body_md5}"
                key = hashlib.sha256(key_raw.encode("utf-8")).hexdigest()
                if key in candidate_keys:
                    errors.append(f"Row {i}: email_key is not unique (duplicate key '{key[:12]}...')")
                else:
                    candidate_keys.add(key)

        if errors:
            summary_msg = f"Schema contract violation: {len(errors)} error(s) detected. First errors: " + "; ".join(errors[:5])
            log.error(summary_msg)
            raise AirflowFailException(summary_msg)

        log.info("Schema contract validated cleanly across %d rows.", len(df_raw))
        return raw_meta

    @task(task_id="load_bronze_batch")
    def load_bronze_batch(validated_meta: Dict[str, Any], dag_run=None) -> Dict[str, Any]:
        df_raw = pq.read_table(Path(validated_meta["raw_path"])).to_pandas()

        stream_fraction = float(os.getenv("STREAM_FRACTION", "0.2"))
        demo_mode_env = os.getenv("DEMO_MODE", "false").strip().lower() in ("1", "true", "yes")
        demo_mode_conf = bool(dag_run and getattr(dag_run, "conf", None) and dag_run.conf.get("demo_mode"))
        demo_mode = demo_mode_env or demo_mode_conf

        # Sort deterministically by UTC timestamp so batch takes first (1 - STREAM_FRACTION)
        # and stream takes the remaining STREAM_FRACTION. Raw columns are NOT modified.
        df_raw["_sort_ts"] = df_raw["timestamp"].apply(parse_utc_timestamp)
        df_sorted = (
            df_raw.sort_values(["_sort_ts", "thread_id", "sender", "message_body"])
            .drop(columns=["_sort_ts"])
            .reset_index(drop=True)
        )

        if demo_mode:
            df_batch = df_sorted
        else:
            split_idx = int(round(len(df_sorted) * (1.0 - stream_fraction)))
            df_batch = df_sorted.iloc[:split_idx].copy()

        source_file_name = Path(validated_meta["source_csv"]).name
        batch_id = f"batch_{validated_meta['file_sha256'][:12]}_sf{stream_fraction}_demo{int(demo_mode)}"
        ingested_at = datetime.now(timezone.utc)

        business_cols = list(df_batch.columns)
        insert_cols = business_cols + ["_source", "_batch_id", "_ingested_at", "_file_name"]

        rows_to_insert = [
            [str(row[c]) for c in business_cols] + ["batch", batch_id, ingested_at, source_file_name]
            for _, row in df_batch.iterrows()
        ]

        client = get_clickhouse_client()
        # Idempotency: delete existing rows for this deterministic _batch_id synchronously before insert
        client.command(
            "ALTER TABLE bronze.emails_batch DELETE WHERE _batch_id = %(batch_id)s SETTINGS mutations_sync = 1",
            parameters={"batch_id": batch_id},
        )
        client.insert("bronze.emails_batch", rows_to_insert, column_names=insert_cols)

        total_bronze_batch = client.command("SELECT count() FROM bronze.emails_batch")
        log.info(
            "Loaded %d raw rows into bronze.emails_batch (batch_id=%s, demo_mode=%s). Table total=%s",
            len(rows_to_insert),
            batch_id,
            demo_mode,
            total_bronze_batch,
        )
        return {
            "batch_id": batch_id,
            "loaded_rows": len(rows_to_insert),
            "demo_mode": demo_mode,
            "bronze_batch_total": int(total_bronze_batch),
        }

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=f"dbt run --select silver --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=f"dbt test --select silver --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"dbt run --select gold --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    @task(task_id="row_count_report")
    def row_count_report(batch_meta: Dict[str, Any]) -> Dict[str, Any]:
        client = get_clickhouse_client()
        report = {
            "bronze_emails_batch": int(client.command("SELECT count() FROM bronze.emails_batch")),
            "bronze_emails_stream": int(client.command("SELECT count() FROM bronze.emails_stream")),
            "silver_emails": int(client.command("SELECT count() FROM silver.emails FINAL")),
            "silver_emails_rejected": int(client.command("SELECT count() FROM silver.emails_rejected")),
            "gold_daily_email_volume": int(client.command("SELECT count() FROM gold.daily_email_volume")),
            "gold_product_satisfaction": int(client.command("SELECT count() FROM gold.product_satisfaction")),
            "gold_email_type_breakdown": int(client.command("SELECT count() FROM gold.email_type_breakdown")),
            "gold_thread_summary": int(client.command("SELECT count() FROM gold.thread_summary")),
            "gold_pipeline_health": int(client.command("SELECT count() FROM gold.pipeline_health")),
            "batch_id": batch_meta["batch_id"],
        }
        log.info("ClickHouse Medallion Row Count Report: %s", report)
        return report

    manifest_info = check_manifest()
    raw_info = read_csv(manifest_info)
    validated_info = validate_contract(raw_info)
    bronze_info = load_bronze_batch(validated_info)

    bronze_info >> dbt_run_silver >> dbt_test_silver >> dbt_run_gold >> dbt_test_gold >> row_count_report(bronze_info)


batch_customer_care_to_clickhouse = batch_customer_care_pipeline()
