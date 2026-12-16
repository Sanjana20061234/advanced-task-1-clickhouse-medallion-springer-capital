"""Scheduled dbt refresh DAG: continuously picks up streamed records from
bronze.emails_stream into silver and gold layers every 5 minutes.
"""

import logging
import os
from datetime import datetime
from pathlib import Path

import clickhouse_connect
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)
DBT_DIR = Path(os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt"))


@dag(
    dag_id="dbt_medallion_refresh",
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["medallion", "dbt", "clickhouse", "refresh"],
)
def dbt_medallion_refresh_pipeline():

    dbt_run_medallion = BashOperator(
        task_id="dbt_run_medallion",
        bash_command=f"dbt run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    dbt_test_medallion = BashOperator(
        task_id="dbt_test_medallion",
        bash_command=f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    @task(task_id="log_health_snapshot")
    def log_health_snapshot():
        client = clickhouse_connect.get_client(
            host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "ch_admin"),
            password=os.getenv("CLICKHOUSE_PASSWORD", ""),
            database="gold",
        )
        rows = client.query(
            "SELECT layer, _source, row_count, latest_ingested_at, freshness_lag_seconds "
            "FROM gold.pipeline_health ORDER BY layer, _source"
        ).result_rows
        for r in rows:
            log.info("pipeline_health: layer=%s source=%s rows=%s latest=%s lag_s=%s", *r)

    dbt_run_medallion >> dbt_test_medallion >> log_health_snapshot()


dbt_medallion_refresh = dbt_medallion_refresh_pipeline()
