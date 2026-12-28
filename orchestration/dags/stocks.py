"""One bounded Airflow run. Windows triggers the local market sessions."""
from datetime import datetime, timezone, timedelta
import os
import subprocess
from airflow.sdk import dag, task


@dag(dag_id="stock_batch", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
     schedule=None, catchup=False, max_active_runs=1,
     default_args={"retries": 1, "retry_delay": timedelta(seconds=15)})
def stock_batch():
    @task(execution_timeout=timedelta(minutes=8))
    def execute(step):
        target = os.environ.get("LAB_TARGET", "local")
        commands = {"capture": ["-m", "pipeline.market_capture"], "sink": ["sink.py"]}
        args = commands.get(step, ["-m", "pipeline.batch", step, "--target", target])
        subprocess.run(["/opt/airflow/labenv/bin/python", *args], cwd="/lab",
                       check=True, timeout=440)
        if step == "export" and os.getenv("LAB_RUN_ID"):
            from pathlib import Path
            Path("/lab/runtime/airflow.done").write_text(os.environ["LAB_RUN_ID"])

    load = execute.override(task_id="minio_to_raw")("load")
    model = execute.override(task_id="dbt_build_and_test")("build")
    publish = execute.override(task_id="publish_gold")("export")
    load >> model >> publish
    if os.getenv("LAB_MODE") in {"hourly", "check"}:
        capture = execute.override(task_id="finnhub_to_kafka", retries=0)("capture")
        sink = execute.override(task_id="kafka_to_minio")("sink")
        capture >> sink >> load


stocks = stock_batch()
