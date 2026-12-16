#!/usr/bin/env python3
"""Run all 8 negative test CSVs through the Airflow batch DAG and prove each
stops at validate_contract while ClickHouse tables remain untouched.
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
FIXTURES = [
    "bad_header_renamed.csv",
    "bad_missing_column.csv",
    "bad_customer_satisfaction.csv",
    "bad_empty_non_nullable.csv",
    "bad_invalid_status.csv",
    "bad_invalid_timestamp.csv",
    "bad_malformed_list.csv",
    "bad_duplicate_key.csv",
]


def load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, v = s.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


def run_cmd(cmd: list[str]) -> str:
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Command failed ({' '.join(cmd)}):\n{res.stderr}\n{res.stdout}")
    return res.stdout.strip()


def ch_scalar(query: str) -> str:
    user = os.getenv("CLICKHOUSE_USER", "ch_admin")
    pw = os.getenv("CLICKHOUSE_PASSWORD", "")
    return run_cmd([
        "docker", "exec", "medallion-clickhouse",
        "clickhouse-client", "--user", user, "--password", pw, "--query", query,
    ])


def main() -> None:
    load_dotenv(ROOT_DIR / ".env")

    # Ensure fixtures exist
    subprocess.run([sys.executable, str(ROOT_DIR / "tests" / "make_bad_csvs.py")], check=True)

    before_batch = int(ch_scalar("SELECT count() FROM bronze.emails_batch"))
    before_silver = int(ch_scalar("SELECT count() FROM silver.emails FINAL"))
    print(f"Baseline ClickHouse counts: bronze.emails_batch={before_batch}, silver.emails={before_silver}")

    for fixture in FIXTURES:
        run_id = f"neg_{fixture.replace('.csv', '')}_{int(time.time())}"
        conf = json.dumps({"csv_filename": f"/opt/airflow/project/tests/data/{fixture}"})
        print(f"\n[negative] Triggering {fixture} (run_id={run_id})...")
        run_cmd([
            "docker", "exec", "medallion-airflow-scheduler",
            "airflow", "dags", "trigger", "batch_customer_care_to_clickhouse",
            "--run-id", run_id, "--conf", conf,
        ])

        # Poll DAG run state up to 90s
        state = "running"
        for _ in range(45):
            out = run_cmd([
                "docker", "exec", "medallion-airflow-scheduler",
                "airflow", "dags", "list-runs", "-d", "batch_customer_care_to_clickhouse",
                "-o", "json",
            ])
            runs = json.loads(out)
            match = next((r for r in runs if r["run_id"] == run_id), None)
            if match and match["state"] in ("failed", "success"):
                state = match["state"]
                break
            time.sleep(2)

        if state != "failed":
            raise AssertionError(f"Expected DAG run {run_id} to fail, got state={state}")

        task_out = run_cmd([
            "docker", "exec", "medallion-airflow-scheduler",
            "airflow", "tasks", "states-for-dag-run", "batch_customer_care_to_clickhouse", run_id,
            "-o", "json",
        ])
        task_states = {t["task_id"]: t["state"] for t in json.loads(task_out)}
        print(f"[negative] Task states: {task_states}")

        if task_states.get("validate_contract") != "failed":
            raise AssertionError(f"{fixture}: validate_contract did not fail: {task_states}")
        if task_states.get("load_bronze_batch") not in ("upstream_failed", None):
            raise AssertionError(f"{fixture}: load_bronze_batch ran unexpectedly: {task_states}")

    after_batch = int(ch_scalar("SELECT count() FROM bronze.emails_batch"))
    after_silver = int(ch_scalar("SELECT count() FROM silver.emails FINAL"))
    print(f"\nPost-test ClickHouse counts: bronze.emails_batch={after_batch}, silver.emails={after_silver}")

    if before_batch != after_batch or before_silver != after_silver:
        raise AssertionError("ClickHouse counts changed during negative tests!")

    print("ALL 8 NEGATIVE TESTS PASSED: every bad CSV stopped at validate_contract and ClickHouse stayed untouched.")


if __name__ == "__main__":
    main()
