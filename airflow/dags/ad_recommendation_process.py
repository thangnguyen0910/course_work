"""Process-only DAG: medallion ETL and ML features (assumes raw data already exists)."""

from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.decorators import task

PROJECT_ROOT = Path(
    os.environ.get("AD_REC_PROJECT_ROOT", str(Path(__file__).resolve().parents[2]))
)
CONFIG_PATH = os.environ.get(
    "AD_REC_CONFIG_PATH",
    str(PROJECT_ROOT / "config" / "generator_config.yaml"),
)

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _import_task(name: str):
    from src.orchestration import tasks as pipeline_tasks

    return getattr(pipeline_tasks, name)


with DAG(
    dag_id="ad_recommendation_process",
    description="Run medallion ETL and ML features on existing raw data",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ad_recommendation", "process"],
    default_args={"owner": "ad-rec", "retries": 1},
) as dag:

    @task
    def bronze() -> dict:
        return _import_task("task_run_bronze")(CONFIG_PATH)

    @task
    def silver() -> dict:
        return _import_task("task_run_silver")(CONFIG_PATH)

    @task
    def gold() -> dict:
        return _import_task("task_run_gold")(CONFIG_PATH)

    @task
    def offline_features() -> dict:
        return _import_task("task_run_offline_features")(CONFIG_PATH)

    @task
    def streaming_features() -> dict:
        return _import_task("task_run_streaming_features")(CONFIG_PATH)

    @task
    def publish_clickhouse() -> dict:
        return _import_task("task_publish_clickhouse")(CONFIG_PATH)

    @task
    def emit_lineage() -> dict:
        return _import_task("task_emit_lineage")(CONFIG_PATH)

    bronze_task = bronze()
    silver_task = silver()
    gold_task = gold()
    offline_task = offline_features()
    streaming_task = streaming_features()
    clickhouse_task = publish_clickhouse()
    lineage_task = emit_lineage()

    bronze_task >> silver_task >> gold_task
    offline_task >> streaming_task >> clickhouse_task >> lineage_task
