"""Standardized CSV alerting module for operational pipeline observability."""

import csv
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.env_loader import get_required_env, load_env
    from scripts.logger import setup_logging
except ImportError:
    from env_loader import get_required_env, load_env
    from logger import setup_logging

logger = logging.getLogger(__name__)

VALID_SEVERITIES = {"CRITICAL", "WARNING", "INFO"}
VALID_ALERT_TYPES = {
    "JOB_FAILURE",
    "PIPELINE_FAILURE",
    "SOURCE_DELAY",
    "SCHEMA_DRIFT",
    "MISMATCHED_DATA_DETECTED",
    "DATA_FRESHNESS_BREACH",
}
ALERT_CSV_COLUMNS = [
    "alert_id",
    "timestamp_utc",
    "alert_date",
    "environment",
    "severity",
    "alert_type",
    "incident_ref",
    "dag_id",
    "task_id",
    "summary",
    "metrics_json",
    "recommended_action",
    "webhook_target",
]


def _get_today_date():
    return datetime.now().strftime("%Y-%m-%d")


def _resolve_run_id(run_id=None):
    for candidate in (
        run_id,
        os.getenv("PIPELINE_RUN_ID"),
        os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
    ):
        if candidate is not None:
            normalized = str(candidate).strip()
            if normalized:
                return normalized
    return None


def _parse_metrics_json(raw_metrics, alert_id, csv_path):
    if raw_metrics is None or not str(raw_metrics).strip():
        return {}
    try:
        parsed = json.loads(raw_metrics)
        if isinstance(parsed, dict):
            return parsed
        return {"value": parsed}
    except (TypeError, json.JSONDecodeError) as exc:
        logger.warning(
            "Could not parse metrics_json for alert %s in %s: %s",
            alert_id,
            csv_path,
            exc,
        )
        return {}


def load_alerts_history(alerts_dir=None, alert_date=None):
    load_env()
    setup_logging()

    target_dir = (
        Path(alerts_dir)
        if alerts_dir is not None
        else Path(get_required_env("ALERTS_DIR"))
    )

    if not target_dir.is_dir():
        return []

    if alert_date is not None:
        date_str = str(alert_date).strip()
        candidate = target_dir / f"alerts_{date_str}.csv"
        csv_files = [candidate] if candidate.is_file() else []
    else:
        csv_files = sorted(
            path for path in target_dir.glob("alerts_*.csv") if path.is_file()
        )

    history = []
    for csv_path in csv_files:
        try:
            with csv_path.open(mode="r", encoding="utf-8", newline="") as csv_file:
                reader = csv.DictReader(csv_file)
                for row in reader:
                    if not row:
                        continue
                    normalized = {
                        col: ("" if row.get(col) is None else str(row.get(col)))
                        for col in ALERT_CSV_COLUMNS
                    }
                    normalized["metrics"] = _parse_metrics_json(
                        normalized["metrics_json"],
                        normalized["alert_id"],
                        csv_path,
                    )
                    history.append(normalized)
        except (OSError, csv.Error) as exc:
            logger.warning("Failed to read alerts CSV %s: %s", csv_path, exc)

    return history


def emit_alert(
    alert_type,
    severity,
    summary,
    task_id=None,
    dag_id=None,
    incident_ref=None,
    metrics=None,
    recommended_action=None,
    alerts_dir=None,
    run_id=None,
):
    load_env()
    setup_logging()

    try:
        severity_norm = str(severity).strip().upper()
        if severity_norm not in VALID_SEVERITIES:
            raise ValueError(
                f"Invalid alert severity '{severity}'. Expected one of {sorted(VALID_SEVERITIES)}."
            )

        alert_type_norm = str(alert_type).strip().upper()
        if not alert_type_norm:
            raise ValueError("alert_type must be a non-empty string.")
        if alert_type_norm not in VALID_ALERT_TYPES:
            logger.warning("Emitting non-standard alert_type: %s", alert_type_norm)

        target_dir = (
            Path(alerts_dir)
            if alerts_dir is not None
            else Path(get_required_env("ALERTS_DIR"))
        )
        target_dir.mkdir(parents=True, exist_ok=True)

        environment = get_required_env("PIPELINE_ENV")
        webhook_target = get_required_env("ALERT_WEBHOOK_URL")

        today = _get_today_date()
        now_utc = datetime.now(timezone.utc)
        timestamp_slug = now_utc.strftime("%Y%m%dT%H%M%SZ")
        unique_suffix = uuid.uuid4().hex[:8]
        alert_id = f"alert_{timestamp_slug}_{unique_suffix}"

        if metrics is None:
            normalized_metrics = {}
        elif isinstance(metrics, dict):
            normalized_metrics = dict(metrics)
        else:
            normalized_metrics = {"value": metrics}

        effective_run_id = _resolve_run_id(run_id)
        existing_run_id = normalized_metrics.get("run_id")
        if effective_run_id is not None and (
            existing_run_id is None or not str(existing_run_id).strip()
        ):
            normalized_metrics["run_id"] = effective_run_id

        metrics_json = json.dumps(normalized_metrics, sort_keys=True, default=str)

        row = {
            "alert_id": alert_id,
            "timestamp_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "alert_date": today,
            "environment": environment,
            "severity": severity_norm,
            "alert_type": alert_type_norm,
            "incident_ref": "" if incident_ref is None else str(incident_ref),
            "dag_id": "" if dag_id is None else str(dag_id),
            "task_id": "" if task_id is None else str(task_id),
            "summary": str(summary),
            "metrics_json": metrics_json,
            "recommended_action": (
                "" if recommended_action is None else str(recommended_action)
            ),
            "webhook_target": webhook_target,
        }

        csv_path = target_dir / f"alerts_{today}.csv"
        write_header = (not csv_path.exists()) or csv_path.stat().st_size == 0

        with csv_path.open(mode="a", encoding="utf-8", newline="") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=ALERT_CSV_COLUMNS)
            if write_header:
                writer.writeheader()
            writer.writerow(row)

        log_msg = (
            "ALERT [%s][%s] id=%s | incident=%s | dag=%s | task=%s | summary=%s | file=%s"
        )
        log_args = (
            severity_norm,
            alert_type_norm,
            alert_id,
            incident_ref,
            dag_id,
            task_id,
            summary,
            csv_path,
        )
        if severity_norm == "CRITICAL":
            logger.error(log_msg, *log_args)
        elif severity_norm == "WARNING":
            logger.warning(log_msg, *log_args)
        else:
            logger.info(log_msg, *log_args)

        return csv_path
    except Exception as exc:
        logger.exception("Failed to emit CSV alert (%s/%s): %s", severity, alert_type, exc)
        raise
