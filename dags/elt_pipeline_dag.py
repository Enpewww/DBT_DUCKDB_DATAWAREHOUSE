"""Airflow DAG orchestrating the Retail DuckDB + dbt Medallion ELT pipeline."""

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.bash import BashOperator
from scripts.alerting import emit_alert
from scripts.env_loader import load_env

logger = logging.getLogger(__name__)

AIRFLOW_PROJECT_DIR = "/opt/airflow/project"
ELT_PYTHON = "/opt/elt_venv/bin/python"
ELT_DBT = "/opt/elt_venv/bin/dbt"


def airflow_failure_alert_callback(context):
    previous_cwd = os.getcwd()
    try:
        if Path(AIRFLOW_PROJECT_DIR).is_dir():
            os.chdir(AIRFLOW_PROJECT_DIR)

        load_env()
        alerts_dir = os.getenv("ALERTS_DIR")
        pipeline_env = os.getenv("PIPELINE_ENV")

        task_instance = context.get("task_instance")
        dag_obj = context.get("dag")
        exception = context.get("exception")
        run_id = context.get("run_id")

        dag_id = dag_obj.dag_id if dag_obj is not None else "Retail_duckdb_elt_pipeline"
        task_id = task_instance.task_id if task_instance is not None else "unknown_task"
        try_number = getattr(task_instance, "try_number", None)
        log_url = getattr(task_instance, "log_url", None)

        summary = f"Airflow task '{task_id}' failed in DAG '{dag_id}': {exception}"
        alert_path = emit_alert(
            alert_type="JOB_FAILURE",
            severity="CRITICAL",
            summary=summary,
            task_id=task_id,
            dag_id=dag_id,
            incident_ref="INCIDENT_JOB_FAILURE",
            metrics={
                "environment": pipeline_env,
                "run_id": run_id,
                "try_number": try_number,
                "log_url": log_url,
                "error_type": type(exception).__name__ if exception is not None else "TaskFailure",
            },
            recommended_action=(
                f"Inspect Airflow logs for '{dag_id}.{task_id}', verify DuckDB lock/state "
                "and upstream source/dbt health, then clear and retry the failed task."
            ),
            alerts_dir=alerts_dir,
        )
        logger.error("Emitted Airflow failure alert CSV at %s for %s.%s", alert_path, dag_id, task_id)
    except Exception as exc:
        logger.exception("Failed to emit Airflow failure alert: %s", exc)
    finally:
        try:
            os.chdir(previous_cwd)
        except OSError as exc:
            logger.warning("Could not restore working directory to %s: %s", previous_cwd, exc)


default_args = {
    "owner": "Retail_data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": airflow_failure_alert_callback,
}

with DAG(
    dag_id="Retail_duckdb_elt_pipeline",
    description=(
        "End-to-end Retail DuckDB + dbt Medallion ELT pipeline with source/schema/mismatch "
        "monitoring, CSV alerting, date-versioned HTML DQ reporting, and unit verification."
    ),
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["Retail", "duckdb", "dbt", "medallion", "elt"],
) as dag:
    check_source_freshness = BashOperator(
        task_id="check_source_freshness",
        bash_command=f"{ELT_PYTHON} scripts/monitoring.py --check source",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    ingest_bronze_raw = BashOperator(
        task_id="ingest_bronze_raw",
        bash_command=f"{ELT_PYTHON} scripts/ingest_raw.py",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    check_schema_drift = BashOperator(
        task_id="check_schema_drift",
        bash_command=f"{ELT_PYTHON} scripts/monitoring.py --check schema",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    dbt_run_medallion = BashOperator(
        task_id="dbt_run_medallion",
        bash_command=(
            f'{ELT_DBT} run --project-dir "$DBT_PROJECT_DIR" '
            '--profiles-dir "$DBT_PROFILES_DIR" '
            '--target "$DBT_TARGET"'
        ),
        cwd=AIRFLOW_PROJECT_DIR,
    )

    dbt_snapshot_mismatches = BashOperator(
        task_id="dbt_snapshot_mismatches",
        bash_command=(
            f'{ELT_DBT} snapshot --project-dir "$DBT_PROJECT_DIR" '
            '--profiles-dir "$DBT_PROFILES_DIR" '
            '--target "$DBT_TARGET"'
        ),
        cwd=AIRFLOW_PROJECT_DIR,
    )

    dbt_test_validation = BashOperator(
        task_id="dbt_test_validation",
        bash_command=(
            f'{ELT_DBT} test --project-dir "$DBT_PROJECT_DIR" '
            '--profiles-dir "$DBT_PROFILES_DIR" '
            '--target "$DBT_TARGET"'
        ),
        cwd=AIRFLOW_PROJECT_DIR,
    )

    evaluate_alerts_and_mismatches = BashOperator(
        task_id="evaluate_alerts_and_mismatches",
        bash_command=f"{ELT_PYTHON} scripts/monitoring.py --check mismatches",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    generate_validation_html = BashOperator(
        task_id="generate_validation_html",
        bash_command=f"{ELT_PYTHON} scripts/generate_validation_report.py",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    run_unit_tests = BashOperator(
        task_id="run_unit_tests",
        bash_command=f"{ELT_PYTHON} -m unittest discover -s unit_test -v",
        cwd=AIRFLOW_PROJECT_DIR,
    )

    (
        check_source_freshness
        >> ingest_bronze_raw
        >> check_schema_drift
        >> dbt_run_medallion
        >> dbt_snapshot_mismatches
        >> dbt_test_validation
        >> evaluate_alerts_and_mismatches
        >> generate_validation_html
        >> run_unit_tests
    )
