"""End-to-end ELT pipeline orchestrator: Bronze check/ingest -> dbt run -> dbt snapshot -> dbt test -> monitoring -> HTML report."""

import argparse
import logging
import os
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
import duckdb

try:
    from scripts.alerting import emit_alert
    from scripts.env_loader import load_env
    from scripts.generate_validation_report import generate_validation_report
    from scripts.ingest_raw import ingest_raw
    from scripts.logger import setup_logging
    from scripts.monitoring import check_schema_drift, evaluate_mismatches_and_freshness
except ImportError:
    from alerting import emit_alert
    from env_loader import load_env
    from generate_validation_report import generate_validation_report
    from ingest_raw import ingest_raw
    from logger import setup_logging
    from monitoring import check_schema_drift, evaluate_mismatches_and_freshness

logger = logging.getLogger(__name__)


def verify_raw_layer(db_path, raw_schema):
    if not db_path.exists():
        logger.warning("DuckDB warehouse not found at %s; raw ingestion required.", db_path)
        return False

    try:
        with duckdb.connect(str(db_path), read_only=True) as con:
            rows = con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = ?",
                [raw_schema],
            ).fetchall()
            existing = {row[0] for row in rows}
    except duckdb.Error as exc:
        logger.exception("Failed to inspect Bronze schema '%s' in %s: %s", raw_schema, db_path, exc)
        raise

    required = {"transactions", "customers", "branches", "_ingestion_audit"}
    missing = required - existing
    if missing:
        logger.warning("Missing Bronze tables in schema '%s': %s", raw_schema, sorted(missing))
    return required.issubset(existing)


def run_dbt_command(dbt_bin, command_args, project_dir, profiles_dir, target):
    cmd = [
        str(dbt_bin),
        *command_args,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
        "--target",
        target,
    ]
    logger.info("Running dbt command: %s", " ".join(cmd))

    try:
        result = subprocess.run(cmd, env=os.environ.copy())
    except (OSError, subprocess.SubprocessError) as exc:
        logger.exception("Failed to execute dbt binary %s: %s", dbt_bin, exc)
        raise RuntimeError(f"Could not execute dbt command: {' '.join(cmd)}") from exc

    if result.returncode != 0:
        logger.error("dbt command failed with exit code %d: %s", result.returncode, " ".join(cmd))
        raise RuntimeError(f"dbt command failed with exit code {result.returncode}: {' '.join(cmd)}")
    logger.info("Completed dbt %s cleanly.", " ".join(command_args))


def find_dbt_executable():
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.is_file():
        return candidate
    which_dbt = shutil.which("dbt")
    if which_dbt:
        return Path(which_dbt)
    raise FileNotFoundError(
        f"dbt executable not found at {candidate} or on PATH."
    )


def require_env(var_name):
    value = os.getenv(var_name)
    if value is None or not str(value).strip():
        raise ValueError(f"Missing required .env variable: {var_name}")
    return str(value).strip()


def _resolve_or_create_run_id(run_id=None):
    for candidate in (
        run_id,
        os.getenv("PIPELINE_RUN_ID"),
        os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
    ):
        if candidate is not None:
            normalized = str(candidate).strip()
            if normalized:
                return normalized
    timestamp_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"run_{timestamp_slug}_{uuid.uuid4().hex[:8]}"


def run_pipeline(
    force_ingest=False,
    full_refresh=False,
    skip_monitoring=False,
    skip_report=False,
    alerts_dir=None,
    output_dir=None,
    run_id=None,
):
    load_env()
    setup_logging()

    db_path = Path(require_env("DUCKDB_PATH"))
    raw_schema = require_env("DBT_RAW_SCHEMA")
    project_dir = Path(require_env("DBT_PROJECT_DIR"))
    profiles_dir = Path(require_env("DBT_PROFILES_DIR"))
    target = require_env("DBT_TARGET")

    previous_pipeline_run_id = os.environ.get("PIPELINE_RUN_ID")
    effective_run_id = _resolve_or_create_run_id(run_id)
    os.environ["PIPELINE_RUN_ID"] = effective_run_id

    try:
        logger.info(
            "Starting ELT pipeline | run_id=%s | target_db=%s | dbt_project=%s | target=%s",
            effective_run_id,
            db_path,
            project_dir,
            target,
        )

        dbt_bin = find_dbt_executable()
        if force_ingest or not verify_raw_layer(db_path, raw_schema):
            logger.info("Running Bronze raw ingestion into schema '%s'...", raw_schema)
            ingest_raw(alerts_dir=alerts_dir)
        else:
            logger.info("Bronze raw layer verified in schema '%s' (skipping re-ingest).", raw_schema)

        run_args = ["run", "--full-refresh"] if full_refresh else ["run"]
        run_dbt_command(dbt_bin, run_args, project_dir, profiles_dir, target)
        run_dbt_command(dbt_bin, ["snapshot"], project_dir, profiles_dir, target)
        run_dbt_command(dbt_bin, ["test"], project_dir, profiles_dir, target)

        if not skip_monitoring:
            logger.info("Running post-test schema drift and mismatch/freshness checks...")
            check_schema_drift(
                db_path=db_path,
                raw_schema=raw_schema,
                alerts_dir=alerts_dir,
            )
            evaluate_mismatches_and_freshness(
                db_path=db_path,
                alerts_dir=alerts_dir,
            )
        else:
            logger.info("Skipping post-test monitoring checks (--skip-monitoring).")

        if not skip_report:
            logger.info("Generating date-versioned HTML data quality observability report...")
            report_path = generate_validation_report(
                db_path=db_path,
                dbt_project_dir=project_dir,
                output_dir=output_dir,
                alerts_dir=alerts_dir,
                run_id=effective_run_id,
            )
            logger.info("Date-versioned HTML observability report generated at %s", report_path)
        else:
            logger.info("Skipping HTML observability report generation (--skip-report).")
    except Exception as exc:
        logger.exception("End-to-end ELT pipeline failed (run_id=%s): %s", effective_run_id, exc)
        try:
            emit_alert(
                alert_type="PIPELINE_FAILURE",
                severity="CRITICAL",
                summary=f"End-to-end ELT pipeline failed: {exc}",
                task_id="run_pipeline",
                incident_ref="Incident 1",
                metrics={
                    "run_id": effective_run_id,
                    "db_path": str(db_path),
                    "dbt_project_dir": str(project_dir),
                    "dbt_target": target,
                    "force_ingest": force_ingest,
                    "full_refresh": full_refresh,
                    "error_type": type(exc).__name__,
                },
                recommended_action=(
                    "Inspect pipeline logs and dbt run_results.json, fix the failing stage, and re-run scripts/run_pipeline.py."
                ),
                alerts_dir=alerts_dir,
                run_id=effective_run_id,
            )
        except Exception as alert_exc:
            logger.warning("Could not emit PIPELINE_FAILURE alert: %s", alert_exc)
        raise
    finally:
        if previous_pipeline_run_id is None:
            os.environ.pop("PIPELINE_RUN_ID", None)
        else:
            os.environ["PIPELINE_RUN_ID"] = previous_pipeline_run_id

    logger.info(
        "End-to-end ELT pipeline completed successfully (run_id=%s, 0 errors).",
        effective_run_id,
    )


def parse_args():
    parser = argparse.ArgumentParser(description="Run retail DuckDB dwh + dbt ELT pipeline.")
    parser.add_argument(
        "--ingest",
        action="store_true",
        help="Force Bronze raw ingestion from CSV before running dbt.",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Pass --full-refresh to dbt run.",
    )
    parser.add_argument(
        "--skip-monitoring",
        action="store_true",
        help="Skip post-test schema drift and mismatch/freshness monitoring checks.",
    )
    parser.add_argument(
        "--skip-report",
        action="store_true",
        help="Skip post-test HTML validation observability report generation.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    try:
        cli_args = parse_args()
        run_pipeline(
            force_ingest=cli_args.ingest,
            full_refresh=cli_args.full_refresh,
            skip_monitoring=cli_args.skip_monitoring,
            skip_report=cli_args.skip_report,
        )
    except Exception:
        logger.exception("Pipeline exited with fatal error.")
        sys.exit(1)
