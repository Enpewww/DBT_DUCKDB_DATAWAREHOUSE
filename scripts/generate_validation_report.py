"""Self-contained HTML Data Quality & Observability report generator."""

import argparse
import html
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
import duckdb

try:
    from scripts.alerting import load_alerts_history
    from scripts.env_loader import get_required_env, load_env
    from scripts.logger import setup_logging
except ImportError:
    from alerting import load_alerts_history
    from env_loader import get_required_env, load_env
    from logger import setup_logging

logger = logging.getLogger(__name__)

SNAPSHOT_TABLES = [
    "snap_mismatched_transactions",
    "snap_mismatched_customers",
    "snap_mismatched_branches",
]
STATUS_PRIORITY = {
    "error": 0,
    "fail": 1,
    "runtime error": 1,
    "warn": 2,
    "skipped": 3,
    "pass": 4,
    "success": 4,
}
RECOVERABLE_ALERT_TYPES = {"PIPELINE_FAILURE", "JOB_FAILURE"}


def _esc(value):
    if value is None or str(value) == "":
        return "-"
    return html.escape(str(value))


def _fmt_int(value):
    if value is None:
        return "-"
    try:
        return f"{int(value):,}"
    except (TypeError, ValueError):
        return _esc(value)


def _fmt_amount(value, currency=None):
    if value is None:
        return "-"
    try:
        formatted = f"{float(value):,.2f}"
        return f"{_esc(currency)} {formatted}" if currency else formatted
    except (TypeError, ValueError):
        return _esc(value)


def _badge(status_text):
    raw = str(status_text or "UNKNOWN").strip()
    norm = raw.upper()
    if norm in (
        "RECONCILED",
        "RECOVERED",
        "PASS",
        "PASSED",
        "SUCCESS",
        "OK",
        "MATCHED",
        "FRESH",
        "HEALTHY",
    ):
        css_class = "badge-ok"
    elif norm in ("WARN", "WARNING", "STALE", "SKIPPED", "DEGRADED"):
        css_class = "badge-warn"
    elif norm in ("FAIL", "FAILED", "ERROR", "CRITICAL", "MISMATCH", "MISSING", "UNHEALTHY"):
        css_class = "badge-crit"
    else:
        css_class = "badge-info"
    return f'<span class="badge {css_class}">{_esc(raw)}</span>'


def _alert_status_badge(status_text, severity=None):
    norm_status = str(status_text or "ACTIVE").strip().upper()
    if norm_status == "RECOVERED":
        return '<span class="badge badge-ok">RECOVERED</span>'
    norm_severity = str(severity or "").strip().upper()
    if norm_severity == "CRITICAL":
        css_class = "badge-crit"
    elif norm_severity == "WARNING":
        css_class = "badge-warn"
    else:
        css_class = "badge-info"
    return f'<span class="badge {css_class}">{_esc(norm_status)}</span>'


def _resolve_run_id(run_id=None):
    for candidate in (
        run_id,
        os.getenv("PIPELINE_RUN_ID"),
        os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
    ):
        if candidate is not None and str(candidate).strip():
            return str(candidate).strip()
    return None


def _parse_utc_timestamp(value):
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _extract_alert_run_id(alert):
    if not isinstance(alert, dict):
        return None
    metrics = alert.get("metrics")
    if not isinstance(metrics, dict):
        raw_metrics = alert.get("metrics_json")
        if raw_metrics:
            try:
                parsed = json.loads(raw_metrics)
                if isinstance(parsed, dict):
                    metrics = parsed
            except (TypeError, json.JSONDecodeError):
                metrics = {}
    if isinstance(metrics, dict):
        raw_run_id = metrics.get("run_id")
        if raw_run_id is not None and str(raw_run_id).strip():
            return str(raw_run_id).strip()
    return None


def _classify_daily_alerts(alerts, dbt_data, all_reconciled, current_run_id=None):
    """Classify daily alerts as ACTIVE vs RECOVERED while preserving full audit history."""
    warehouse_recovered = bool(
        dbt_data
        and dbt_data.get("available")
        and int(dbt_data.get("failed") or 0) == 0
        and all_reconciled
    )
    dbt_generated_dt = (
        _parse_utc_timestamp(dbt_data.get("generated_at")) if dbt_data else None
    )
    normalized_current_run_id = (
        str(current_run_id).strip()
        if current_run_id is not None and str(current_run_id).strip()
        else None
    )

    classified_alerts = []
    active_critical = 0
    active_warning = 0
    active_info = 0
    recovered_critical = 0
    recovered_warning = 0
    recovered_info = 0
    total_critical = 0
    total_warning = 0
    total_info = 0

    for alert in alerts or []:
        severity = str(alert.get("severity", "")).strip().upper()
        alert_type = str(alert.get("alert_type", "")).strip().upper()
        alert_dt = _parse_utc_timestamp(alert.get("timestamp_utc"))
        alert_run_id = _extract_alert_run_id(alert)

        is_recovered = False
        if warehouse_recovered and alert_type in RECOVERABLE_ALERT_TYPES:
            if normalized_current_run_id is not None and alert_run_id is not None:
                if alert_run_id != normalized_current_run_id:
                    if alert_dt is None or dbt_generated_dt is None:
                        is_recovered = True
                    else:
                        is_recovered = alert_dt <= dbt_generated_dt
            else:
                if alert_dt is not None and dbt_generated_dt is not None:
                    is_recovered = alert_dt < dbt_generated_dt

        status = "RECOVERED" if is_recovered else "ACTIVE"

        if severity == "CRITICAL":
            total_critical += 1
            if is_recovered:
                recovered_critical += 1
            else:
                active_critical += 1
        elif severity == "WARNING":
            total_warning += 1
            if is_recovered:
                recovered_warning += 1
            else:
                active_warning += 1
        elif severity == "INFO":
            total_info += 1
            if is_recovered:
                recovered_info += 1
            else:
                active_info += 1

        enriched = dict(alert)
        enriched["alert_status"] = status
        enriched["is_recovered"] = is_recovered
        enriched["run_id"] = alert_run_id
        classified_alerts.append(enriched)

    recovered_total = sum(1 for item in classified_alerts if item["is_recovered"])
    active_total = len(classified_alerts) - recovered_total

    return {
        "alerts": classified_alerts,
        "total": len(classified_alerts),
        "active_total": active_total,
        "recovered_total": recovered_total,
        "active_critical": active_critical,
        "active_warning": active_warning,
        "active_info": active_info,
        "recovered_critical": recovered_critical,
        "recovered_warning": recovered_warning,
        "recovered_info": recovered_info,
        "total_critical": total_critical,
        "total_warning": total_warning,
        "total_info": total_info,
    }


def _load_dbt_artifacts(project_dir):
    target_dir = project_dir / "target"
    run_results_path = target_dir / "run_results.json"
    manifest_path = target_dir / "manifest.json"

    artifact_data = {
        "available": False,
        "dbt_version": None,
        "generated_at": None,
        "command": None,
        "elapsed_time": None,
        "total": 0,
        "passed": 0,
        "failed": 0,
        "warned": 0,
        "skipped": 0,
        "rows": [],
    }

    if not run_results_path.is_file():
        logger.warning("dbt run_results.json not found at %s; rendering empty dbt section.", run_results_path)
        return artifact_data

    manifest_nodes = {}
    if manifest_path.is_file():
        try:
            manifest_json = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest_nodes = manifest_json.get("nodes", {}) or {}
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Could not parse dbt manifest.json at %s: %s", manifest_path, exc)

    try:
        run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Could not parse dbt run_results.json at %s: %s", run_results_path, exc)
        return artifact_data

    metadata = run_results.get("metadata", {}) or {}
    args = run_results.get("args", {}) or {}
    raw_results = run_results.get("results", []) or []

    parsed_rows = []
    passed = 0
    failed = 0
    warned = 0
    skipped = 0

    for item in raw_results:
        unique_id = item.get("unique_id", "")
        node_meta = manifest_nodes.get(unique_id, {}) or {}
        status = str(item.get("status", "unknown")).lower()
        exec_time = float(item.get("execution_time") or 0.0)
        failures = item.get("failures")

        if status in ("pass", "success"):
            passed += 1
        elif status in ("fail", "error", "runtime error"):
            failed += 1
        elif status == "warn":
            warned += 1
        else:
            skipped += 1

        parsed_rows.append(
            {
                "unique_id": unique_id,
                "name": node_meta.get("name") or unique_id.split(".")[-1],
                "resource_type": node_meta.get("resource_type") or unique_id.split(".")[0],
                "schema": node_meta.get("schema") or "-",
                "status": status.upper(),
                "status_rank": STATUS_PRIORITY.get(status, 2),
                "failures": failures if failures is not None else 0,
                "execution_time": round(exec_time, 4),
                "message": item.get("message") or "",
            }
        )

    parsed_rows.sort(key=lambda r: (r["status_rank"], -r["execution_time"], r["unique_id"]))

    artifact_data.update(
        {
            "available": True,
            "dbt_version": metadata.get("dbt_version"),
            "generated_at": metadata.get("generated_at"),
            "command": args.get("which") or args.get("invocation_command") or "dbt",
            "elapsed_time": round(float(run_results.get("elapsed_time") or 0.0), 3),
            "total": len(parsed_rows),
            "passed": passed,
            "failed": failed,
            "warned": warned,
            "skipped": skipped,
            "rows": parsed_rows,
        }
    )
    return artifact_data


def _collect_dwh_metrics(db_path, schemas):
    dwh_data = {
        "available": False,
        "error": None,
        "reconciliation": [],
        "quarantine": [],
        "quarantine_total": 0,
        "snapshots": [],
        "snapshot_active_total": 0,
        "ingestion_audit": [],
        "freshness": {},
        "currency_totals": [],
    }

    if not db_path.is_file():
        dwh_data["error"] = f"DuckDB file not found at {db_path}"
        logger.warning(dwh_data["error"])
        return dwh_data

    raw_schema = schemas["raw"]
    silver_schema = schemas["silver"]
    gold_schema = schemas["gold"]
    mart_schema = schemas["mart"]
    snapshot_schema = schemas["snapshot"]

    try:
        with duckdb.connect(str(db_path), read_only=True) as con:
            dwh_data["available"] = True

            try:
                recon_rows = con.execute(
                    f"""
                    SELECT
                        entity_name,
                        bronze_row_count,
                        silver_clean_row_count,
                        quarantine_row_count,
                        mismatch_snapshot_row_count,
                        gold_row_count,
                        gold_unknown_member_count,
                        bronze_to_silver_variance,
                        silver_to_gold_variance,
                        reconciliation_status,
                        audited_at
                    FROM {mart_schema}.mart_dq_reconciliation_audit
                    ORDER BY entity_name
                    """
                ).fetchall()
                dwh_data["reconciliation"] = [
                    {
                        "entity_name": r[0],
                        "bronze_row_count": int(r[1]),
                        "silver_clean_row_count": int(r[2]),
                        "quarantine_row_count": int(r[3]),
                        "mismatch_snapshot_row_count": int(r[4]),
                        "gold_row_count": int(r[5]),
                        "gold_unknown_member_count": int(r[6]),
                        "bronze_to_silver_variance": int(r[7]),
                        "silver_to_gold_variance": int(r[8]),
                        "reconciliation_status": r[9],
                        "audited_at": str(r[10]) if r[10] is not None else "-",
                    }
                    for r in recon_rows
                ]
            except duckdb.Error as exc:
                logger.warning("Could not query %s.mart_dq_reconciliation_audit: %s", mart_schema, exc)

            try:
                q_rows = con.execute(
                    f"""
                    SELECT source_table, quarantine_reason, COUNT(*) AS record_count
                    FROM {silver_schema}.quarantine_records
                    GROUP BY source_table, quarantine_reason
                    ORDER BY record_count DESC, source_table, quarantine_reason
                    """
                ).fetchall()
                dwh_data["quarantine"] = [
                    {
                        "source_table": r[0],
                        "quarantine_reason": r[1],
                        "record_count": int(r[2]),
                    }
                    for r in q_rows
                ]
                dwh_data["quarantine_total"] = sum(r["record_count"] for r in dwh_data["quarantine"])
            except duckdb.Error as exc:
                logger.warning("Could not query %s.quarantine_records: %s", silver_schema, exc)

            for snap_table in SNAPSHOT_TABLES:
                fq_snap = f"{snapshot_schema}.{snap_table}"
                try:
                    snap_counts = con.execute(
                        f"""
                        SELECT
                            COUNT(*) FILTER (WHERE dbt_valid_to IS NULL) AS active_rows,
                            COUNT(*) AS total_versions,
                            MAX(dbt_valid_from) AS latest_valid_from
                        FROM {fq_snap}
                        """
                    ).fetchone()
                    cat_rows = con.execute(
                        f"""
                        SELECT mismatch_category, COUNT(*) AS cnt
                        FROM {fq_snap}
                        WHERE dbt_valid_to IS NULL
                        GROUP BY mismatch_category
                        ORDER BY cnt DESC, mismatch_category
                        """
                    ).fetchall()
                    active_rows = int(snap_counts[0] or 0)
                    dwh_data["snapshot_active_total"] += active_rows
                    dwh_data["snapshots"].append(
                        {
                            "snapshot_table": fq_snap,
                            "active_rows": active_rows,
                            "total_versions": int(snap_counts[1] or 0),
                            "latest_valid_from": str(snap_counts[2]) if snap_counts[2] is not None else "-",
                            "categories": ", ".join(f"{r[0]}: {int(r[1]):,}" for r in cat_rows) or "-",
                        }
                    )
                except duckdb.Error as exc:
                    logger.warning("Could not query %s: %s", fq_snap, exc)

            try:
                audit_rows = con.execute(
                    f"""
                    SELECT
                        table_name,
                        batch_id,
                        source_file,
                        row_count,
                        column_count,
                        schema_hash,
                        ingested_at,
                        status
                    FROM {raw_schema}._ingestion_audit
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY table_name
                        ORDER BY ingested_at DESC
                    ) = 1
                    ORDER BY table_name
                    """
                ).fetchall()
                dwh_data["ingestion_audit"] = [
                    {
                        "table_name": r[0],
                        "batch_id": r[1],
                        "source_file": r[2],
                        "row_count": int(r[3]),
                        "column_count": int(r[4]),
                        "schema_hash": r[5],
                        "ingested_at": str(r[6]) if r[6] is not None else "-",
                        "status": r[7],
                    }
                    for r in audit_rows
                ]
            except duckdb.Error as exc:
                logger.warning("Could not query %s._ingestion_audit: %s", raw_schema, exc)

            try:
                fresh_row = con.execute(
                    f"""
                    SELECT
                        COUNT(*) AS total_tx,
                        MIN(transaction_date) AS min_tx_date,
                        MAX(transaction_date) AS max_tx_date,
                        MAX(updated_at) AS max_updated_at,
                        MAX(_ingested_at) AS max_ingested_at,
                        SUM(CASE WHEN is_broken_customer_fk OR is_broken_branch_fk THEN 1 ELSE 0 END) AS broken_fk_tx,
                        SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_tx,
                        SUM(CASE WHEN is_late_updated THEN 1 ELSE 0 END) AS late_updated_tx
                    FROM {gold_schema}.fct_transactions
                    """
                ).fetchone()
                dwh_data["freshness"] = {
                    "total_tx": int(fresh_row[0] or 0),
                    "min_tx_date": str(fresh_row[1]) if fresh_row[1] is not None else "-",
                    "max_tx_date": str(fresh_row[2]) if fresh_row[2] is not None else "-",
                    "max_updated_at": str(fresh_row[3]) if fresh_row[3] is not None else "-",
                    "max_ingested_at": str(fresh_row[4]) if fresh_row[4] is not None else "-",
                    "broken_fk_tx": int(fresh_row[5] or 0),
                    "fraud_tx": int(fresh_row[6] or 0),
                    "late_updated_tx": int(fresh_row[7] or 0),
                }

                curr_rows = con.execute(
                    f"""
                    SELECT
                        currency,
                        COUNT(*) AS tx_count,
                        SUM(amount) AS total_amount,
                        ROUND(AVG(amount), 2) AS avg_amount,
                        SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_count
                    FROM {gold_schema}.fct_transactions
                    GROUP BY currency
                    ORDER BY currency
                    """
                ).fetchall()
                dwh_data["currency_totals"] = [
                    {
                        "currency": r[0],
                        "tx_count": int(r[1]),
                        "total_amount": float(r[2] or 0.0),
                        "avg_amount": float(r[3] or 0.0),
                        "fraud_count": int(r[4] or 0),
                    }
                    for r in curr_rows
                ]
            except duckdb.Error as exc:
                logger.warning("Could not query %s.fct_transactions: %s", gold_schema, exc)
    except duckdb.Error as exc:
        dwh_data["error"] = str(exc)
        logger.warning("Failed to open DuckDB warehouse %s: %s", db_path, exc)

    return dwh_data


def _render_html(
    report_date,
    generated_at_utc,
    environment,
    sla_hours,
    db_path,
    dbt_data,
    dwh_data,
    alerts,
    current_run_id=None,
):
    recon_rows = dwh_data["reconciliation"]
    all_reconciled = bool(recon_rows) and all(
        r["reconciliation_status"] == "RECONCILED"
        and r["bronze_to_silver_variance"] == 0
        and r["silver_to_gold_variance"] == 0
        for r in recon_rows
    )
    recon_label = "RECONCILED" if all_reconciled else ("MISMATCH" if recon_rows else "PENDING")

    alert_summary = _classify_daily_alerts(
        alerts=alerts,
        dbt_data=dbt_data,
        all_reconciled=all_reconciled,
        current_run_id=current_run_id,
    )
    classified_alerts = alert_summary["alerts"]
    active_crit_alerts = alert_summary["active_critical"]
    active_warn_alerts = alert_summary["active_warning"]
    recovered_crit_alerts = alert_summary["recovered_critical"]
    recovered_total_alerts = alert_summary["recovered_total"]

    if dbt_data["failed"] > 0 or active_crit_alerts > 0 or recon_label == "MISMATCH":
        overall_health = "CRITICAL"
    elif active_warn_alerts > 0 or dbt_data["warned"] > 0 or not dbt_data["available"]:
        overall_health = "WARNING"
    else:
        overall_health = "HEALTHY"

    recon_html_rows = []
    for row in recon_rows:
        recon_html_rows.append(
            "<tr>"
            f"<td><strong>{_esc(row['entity_name'])}</strong></td>"
            f"<td class='num'>{_fmt_int(row['bronze_row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['silver_clean_row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['quarantine_row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['mismatch_snapshot_row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['gold_row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['gold_unknown_member_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['bronze_to_silver_variance'])}</td>"
            f"<td class='num'>{_fmt_int(row['silver_to_gold_variance'])}</td>"
            f"<td>{_badge(row['reconciliation_status'])}</td>"
            "</tr>"
        )
    if not recon_html_rows:
        recon_html_rows.append(
            "<tr><td colspan='10' class='empty'>No reconciliation rows available yet.</td></tr>"
        )

    currency_html_rows = []
    for row in dwh_data["currency_totals"]:
        currency_html_rows.append(
            "<tr>"
            f"<td><strong>{_esc(row['currency'])}</strong></td>"
            f"<td class='num'>{_fmt_int(row['tx_count'])}</td>"
            f"<td class='num'>{_fmt_amount(row['total_amount'], row['currency'])}</td>"
            f"<td class='num'>{_fmt_amount(row['avg_amount'], row['currency'])}</td>"
            f"<td class='num'>{_fmt_int(row['fraud_count'])}</td>"
            "</tr>"
        )
    if not currency_html_rows:
        currency_html_rows.append(
            "<tr><td colspan='5' class='empty'>No Gold transaction currency aggregates available yet.</td></tr>"
        )

    dbt_html_rows = []
    for row in dbt_data["rows"]:
        dbt_html_rows.append(
            "<tr>"
            f"<td>{_badge(row['status'])}</td>"
            f"<td><code>{_esc(row['name'])}</code></td>"
            f"<td>{_esc(row['resource_type'])}</td>"
            f"<td>{_esc(row['schema'])}</td>"
            f"<td class='num'>{_fmt_int(row['failures'])}</td>"
            f"<td class='num'>{row['execution_time']:.4f}s</td>"
            f"<td>{_esc(row['message'])}</td>"
            "</tr>"
        )
    if not dbt_html_rows:
        dbt_html_rows.append(
            "<tr><td colspan='7' class='empty'>dbt target/run_results.json has not been generated yet.</td></tr>"
        )

    quarantine_html_rows = []
    for row in dwh_data["quarantine"]:
        quarantine_html_rows.append(
            "<tr>"
            f"<td><code>{_esc(row['source_table'])}</code></td>"
            f"<td>{_esc(row['quarantine_reason'])}</td>"
            f"<td class='num'>{_fmt_int(row['record_count'])}</td>"
            "</tr>"
        )
    if not quarantine_html_rows:
        quarantine_html_rows.append(
            "<tr><td colspan='3' class='empty'>No quarantined records found.</td></tr>"
        )

    snapshot_html_rows = []
    for row in dwh_data["snapshots"]:
        snapshot_html_rows.append(
            "<tr>"
            f"<td><code>{_esc(row['snapshot_table'])}</code></td>"
            f"<td class='num'>{_fmt_int(row['active_rows'])}</td>"
            f"<td class='num'>{_fmt_int(row['total_versions'])}</td>"
            f"<td>{_esc(row['categories'])}</td>"
            f"<td>{_esc(row['latest_valid_from'])}</td>"
            "</tr>"
        )
    if not snapshot_html_rows:
        snapshot_html_rows.append(
            "<tr><td colspan='5' class='empty'>No SCD2 mismatch snapshot data available yet.</td></tr>"
        )

    audit_html_rows = []
    for row in dwh_data["ingestion_audit"]:
        audit_html_rows.append(
            "<tr>"
            f"<td><code>{_esc(row['table_name'])}</code></td>"
            f"<td><code>{_esc(row['batch_id'])}</code></td>"
            f"<td class='num'>{_fmt_int(row['row_count'])}</td>"
            f"<td class='num'>{_fmt_int(row['column_count'])}</td>"
            f"<td><code>{_esc(row['schema_hash'])}</code></td>"
            f"<td>{_esc(row['ingested_at'])}</td>"
            f"<td>{_badge(row['status'])}</td>"
            "</tr>"
        )
    if not audit_html_rows:
        audit_html_rows.append(
            "<tr><td colspan='7' class='empty'>No Bronze ingestion audit history available yet.</td></tr>"
        )

    alert_html_rows = []
    for alert in reversed(classified_alerts):
        alert_status = alert.get("alert_status", "ACTIVE")
        alert_html_rows.append(
            "<tr>"
            f"<td>{_esc(alert.get('timestamp_utc'))}</td>"
            f"<td>{_badge(alert.get('severity'))}</td>"
            f"<td>{_alert_status_badge(alert_status, alert.get('severity'))}</td>"
            f"<td><code>{_esc(alert.get('alert_type'))}</code></td>"
            f"<td>{_esc(alert.get('incident_ref'))}</td>"
            f"<td><code>{_esc(alert.get('task_id'))}</code></td>"
            f"<td>{_esc(alert.get('summary'))}</td>"
            f"<td>{_esc(alert.get('recommended_action'))}</td>"
            "</tr>"
        )
    if not alert_html_rows:
        alert_html_rows.append(
            f"<tr><td colspan='8' class='empty'>No operational alerts recorded in alerts_{_esc(report_date)}.csv.</td></tr>"
        )

    if recovered_total_alerts > 0:
        if recovered_crit_alerts > 0 and recovered_crit_alerts == recovered_total_alerts:
            alerts_kpi_sub = (
                f"Active CRITICAL: {active_crit_alerts} "
                f"({recovered_crit_alerts} recovered) &middot; "
                f"WARNING: {active_warn_alerts}"
            )
        else:
            alerts_kpi_sub = (
                f"Active CRITICAL: {active_crit_alerts} &middot; "
                f"WARNING: {active_warn_alerts} &middot; "
                f"Recovered: {recovered_total_alerts}"
            )
    else:
        alerts_kpi_sub = (
            f"CRITICAL: {active_crit_alerts} &middot; WARNING: {active_warn_alerts}"
        )

    run_id_meta = f" &middot; Run ID: {_esc(current_run_id)}" if current_run_id else ""

    freshness = dwh_data["freshness"]
    dbt_summary_label = (
        f"{dbt_data['passed']}/{dbt_data['total']} Passed"
        if dbt_data["available"]
        else "Not Run Yet"
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Retail Data Quality &amp; Observability Report</title>
<style>
  :root {{
    --bg: #f4f6f9;
    --surface: #ffffff;
    --border: #dfe4ec;
    --text: #1b2430;
    --muted: #5c6b7d;
    --accent: #1d4ed8;
    --ok-bg: #dcfce7;
    --ok-fg: #166534;
    --warn-bg: #fef3c7;
    --warn-fg: #92400e;
    --crit-bg: #fee2e2;
    --crit-fg: #991b1b;
    --info-bg: #dbeafe;
    --info-fg: #1e40af;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    padding: 24px;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
  }}
  .container {{ max-width: 1280px; margin: 0 auto; }}
  header {{
    background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 100%);
    color: #ffffff;
    padding: 24px 28px;
    border-radius: 12px;
    margin-bottom: 20px;
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
  }}
  header h1 {{ margin: 0 0 6px 0; font-size: 22px; }}
  header p {{ margin: 0; font-size: 13px; color: #cbd5e1; }}
  .kpi-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    gap: 14px;
    margin-bottom: 22px;
  }}
  .kpi-card {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px 18px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  }}
  .kpi-label {{
    font-size: 12px;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--muted);
    margin-bottom: 8px;
  }}
  .kpi-value {{ font-size: 22px; font-weight: 700; color: var(--text); }}
  .kpi-sub {{ font-size: 12px; color: var(--muted); margin-top: 4px; }}
  section {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 18px 20px;
    margin-bottom: 18px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  }}
  section h2 {{
    margin: 0 0 12px 0;
    font-size: 16px;
    color: var(--text);
    border-bottom: 1px solid var(--border);
    padding-bottom: 8px;
  }}
  .meta-bar {{
    display: flex;
    flex-wrap: wrap;
    gap: 16px;
    font-size: 13px;
    color: var(--muted);
    margin-bottom: 12px;
  }}
  .table-wrap {{ overflow-x: auto; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{
    padding: 9px 10px;
    border-bottom: 1px solid var(--border);
    text-align: left;
    vertical-align: top;
  }}
  th {{
    background: #f8fafc;
    font-weight: 600;
    color: #334155;
    white-space: nowrap;
  }}
  td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  td.empty {{ text-align: center; color: var(--muted); padding: 18px; font-style: italic; }}
  code {{
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 12px;
    background: #f1f5f9;
    padding: 2px 5px;
    border-radius: 4px;
  }}
  .badge {{
    display: inline-block;
    padding: 2px 9px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.03em;
    white-space: nowrap;
  }}
  .badge-ok {{ background: var(--ok-bg); color: var(--ok-fg); }}
  .badge-warn {{ background: var(--warn-bg); color: var(--warn-fg); }}
  .badge-crit {{ background: var(--crit-bg); color: var(--crit-fg); }}
  .badge-info {{ background: var(--info-bg); color: var(--info-fg); }}
  .split-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(420px, 1fr));
    gap: 18px;
  }}
  footer {{
    text-align: center;
    font-size: 12px;
    color: var(--muted);
    margin-top: 12px;
  }}
</style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>Retail DuckDB + dbt Data Quality &amp; Observability Report</h1>
      <p>Report Date: {_esc(report_date)} &middot; Environment: {_esc(environment)} &middot; Warehouse: {_esc(db_path)} &middot; Freshness SLA: {_esc(sla_hours)}h{run_id_meta} &middot; Generated: {_esc(generated_at_utc)}</p>
    </div>
    <div>{_badge(overall_health)}</div>
  </header>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Reconciliation Audit</div>
      <div class="kpi-value">{_badge(recon_label)}</div>
      <div class="kpi-sub">{len(recon_rows)} entities audited</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">dbt Validation Results</div>
      <div class="kpi-value">{_esc(dbt_summary_label)}</div>
      <div class="kpi-sub">Failed: {dbt_data['failed']} &middot; Warned: {dbt_data['warned']}</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Quarantined Records</div>
      <div class="kpi-value">{_fmt_int(dwh_data['quarantine_total'])}</div>
      <div class="kpi-sub">Isolated in silver.quarantine_records</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Active SCD2 Mismatches</div>
      <div class="kpi-value">{_fmt_int(dwh_data['snapshot_active_total'])}</div>
      <div class="kpi-sub">Tracked in snapshots.snap_mismatched_*</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Gold Transactions</div>
      <div class="kpi-value">{_fmt_int(freshness.get('total_tx'))}</div>
      <div class="kpi-sub">Broken FK: {_fmt_int(freshness.get('broken_fk_tx'))} &middot; Fraud: {_fmt_int(freshness.get('fraud_tx'))}</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Operational Alerts</div>
      <div class="kpi-value">{_fmt_int(len(classified_alerts))}</div>
      <div class="kpi-sub">{alerts_kpi_sub}</div>
    </div>
  </div>

  <section>
    <h2>1. Medallion Reconciliation (Bronze &rarr; Silver &rarr; Quarantine &rarr; Snapshot &rarr; Gold &rarr; Mart)</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Entity</th>
            <th class="num">Bronze Rows</th>
            <th class="num">Silver Clean</th>
            <th class="num">Quarantine</th>
            <th class="num">Mismatch Snapshot</th>
            <th class="num">Gold Rows</th>
            <th class="num">Unknown Members</th>
            <th class="num">Bronze&rarr;Silver Var</th>
            <th class="num">Silver&rarr;Gold Var</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>{''.join(recon_html_rows)}</tbody>
      </table>
    </div>
  </section>

  <section>
    <h2>2. Gold Transactions Currency Totals (IDR &amp; USD Strictly Separated) &amp; Freshness</h2>
    <div class="meta-bar">
      <span><strong>Min Tx Date:</strong> {_esc(freshness.get('min_tx_date'))}</span>
      <span><strong>Max Tx Date:</strong> {_esc(freshness.get('max_tx_date'))}</span>
      <span><strong>Max Updated At:</strong> {_esc(freshness.get('max_updated_at'))}</span>
      <span><strong>Max Ingested At:</strong> {_esc(freshness.get('max_ingested_at'))}</span>
      <span><strong>Late-Updated Tx:</strong> {_fmt_int(freshness.get('late_updated_tx'))}</span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Currency</th>
            <th class="num">Transaction Count</th>
            <th class="num">Total Amount</th>
            <th class="num">Average Amount</th>
            <th class="num">Fraud Flagged Count</th>
          </tr>
        </thead>
        <tbody>{''.join(currency_html_rows)}</tbody>
      </table>
    </div>
  </section>

  <section>
    <h2>3. dbt Execution &amp; Test Results (Failures First)</h2>
    <div class="meta-bar">
      <span><strong>Command:</strong> {_esc(dbt_data.get('command'))}</span>
      <span><strong>dbt Version:</strong> {_esc(dbt_data.get('dbt_version'))}</span>
      <span><strong>Generated At:</strong> {_esc(dbt_data.get('generated_at'))}</span>
      <span><strong>Elapsed:</strong> {_esc(dbt_data.get('elapsed_time'))}s</span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Status</th>
            <th>Node / Test Name</th>
            <th>Resource Type</th>
            <th>Schema</th>
            <th class="num">Failures</th>
            <th class="num">Execution Time</th>
            <th>Message</th>
          </tr>
        </thead>
        <tbody>{''.join(dbt_html_rows)}</tbody>
      </table>
    </div>
  </section>

  <div class="split-grid">
    <section>
      <h2>4. Quarantine Breakdown (silver.quarantine_records)</h2>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Source Table</th>
              <th>Quarantine Reason</th>
              <th class="num">Records</th>
            </tr>
          </thead>
          <tbody>{''.join(quarantine_html_rows)}</tbody>
        </table>
      </div>
    </section>

    <section>
      <h2>5. SCD Type 2 Mismatch Snapshots</h2>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Snapshot Table</th>
              <th class="num">Active Rows</th>
              <th class="num">Total Versions</th>
              <th>Active Categories</th>
              <th>Latest Valid From</th>
            </tr>
          </thead>
          <tbody>{''.join(snapshot_html_rows)}</tbody>
        </table>
      </div>
    </section>
  </div>

  <section>
    <h2>6. Bronze Schema Governance (raw._ingestion_audit)</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Table</th>
            <th>Latest Batch ID</th>
            <th class="num">Row Count</th>
            <th class="num">Columns</th>
            <th>Schema Hash</th>
            <th>Ingested At</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>{''.join(audit_html_rows)}</tbody>
      </table>
    </div>
  </section>

  <section>
    <h2>7. Operational CSV Alerts History (<code>alerts_{_esc(report_date)}.csv</code>)</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Timestamp (UTC)</th>
            <th>Severity</th>
            <th>Status</th>
            <th>Alert Type</th>
            <th>Incident Ref</th>
            <th>Task ID</th>
            <th>Summary</th>
            <th>Recommended Action</th>
          </tr>
        </thead>
        <tbody>{''.join(alert_html_rows)}</tbody>
      </table>
    </div>
  </section>

  <footer>
    Self-contained observability artifact generated by scripts/generate_validation_report.py (zero external CDN dependencies).
  </footer>
</div>
</body>
</html>
"""


def generate_validation_report(
    db_path=None,
    dbt_project_dir=None,
    output_dir=None,
    alerts_dir=None,
    run_id=None,
):
    load_env()
    setup_logging()

    try:
        target_db = (
            Path(db_path)
            if db_path is not None
            else Path(get_required_env("DUCKDB_PATH"))
        )
        project_dir = (
            Path(dbt_project_dir)
            if dbt_project_dir is not None
            else Path(get_required_env("DBT_PROJECT_DIR"))
        )
        html_dir = (
            Path(output_dir)
            if output_dir is not None
            else Path(get_required_env("VALIDATION_HTML_DIR"))
        )
        resolved_alerts_dir = (
            Path(alerts_dir)
            if alerts_dir is not None
            else Path(get_required_env("ALERTS_DIR"))
        )

        environment = get_required_env("PIPELINE_ENV")
        sla_hours = get_required_env("FRESHNESS_SLA_HOURS")
        schemas = {
            "raw": get_required_env("DBT_RAW_SCHEMA"),
            "silver": get_required_env("DBT_SILVER_SCHEMA"),
            "gold": get_required_env("DBT_GOLD_SCHEMA"),
            "mart": get_required_env("DBT_MART_SCHEMA"),
            "snapshot": get_required_env("DBT_SNAPSHOT_SCHEMA"),
        }

        today = datetime.now().strftime("%Y-%m-%d")
        now_utc = datetime.now(timezone.utc)
        generated_at_utc = now_utc.isoformat().replace("+00:00", "Z")

        effective_run_id = _resolve_run_id(run_id)

        dbt_data = _load_dbt_artifacts(project_dir)
        dwh_data = _collect_dwh_metrics(target_db, schemas)
        alerts = load_alerts_history(alerts_dir=resolved_alerts_dir)

        report_html = _render_html(
            report_date=today,
            generated_at_utc=generated_at_utc,
            environment=environment,
            sla_hours=sla_hours,
            db_path=target_db,
            dbt_data=dbt_data,
            dwh_data=dwh_data,
            alerts=alerts,
            current_run_id=effective_run_id,
        )

        html_dir.mkdir(parents=True, exist_ok=True)
        report_path = html_dir / f"dq_observability_report_{today}.html"
        report_path.write_text(report_html, encoding="utf-8")

        logger.info(
            "Generated date-versioned HTML validation observability report -> %s",
            report_path,
        )
        return report_path
    except Exception as exc:
        logger.exception("Failed to generate HTML validation report: %s", exc)
        raise


def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate self-contained HTML Data Quality & Observability report."
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional override directory for HTML output (defaults to VALIDATION_HTML_DIR).",
    )
    parser.add_argument(
        "--alerts-dir",
        default=None,
        help="Optional override directory for CSV alerts history (defaults to ALERTS_DIR).",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional pipeline run identifier (defaults to PIPELINE_RUN_ID or AIRFLOW_CTX_DAG_RUN_ID).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    try:
        cli_args = parse_args()
        generate_validation_report(
            output_dir=cli_args.output_dir,
            alerts_dir=cli_args.alerts_dir,
            run_id=cli_args.run_id,
        )
    except Exception:
        logger.exception("Fatal error while generating HTML validation report.")
        sys.exit(1)
