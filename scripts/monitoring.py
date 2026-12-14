"""Operational monitoring checks for source freshness, schema drift, mismatches, and SLA lag."""

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
import duckdb

try:
    from scripts.alerting import emit_alert
    from scripts.env_loader import get_required_env, load_env
    from scripts.ingest_raw import get_schema_hash
    from scripts.logger import setup_logging
except ImportError:
    from alerting import emit_alert
    from env_loader import get_required_env, load_env
    from ingest_raw import get_schema_hash
    from logger import setup_logging

logger = logging.getLogger(__name__)

EXPECTED_SOURCE_FILES = ["customers.csv", "transactions.csv", "branches.csv"]
SNAPSHOT_TABLES = [
    ("snap_mismatched_transactions", "transaction_id"),
    ("snap_mismatched_customers", "customer_id"),
    ("snap_mismatched_branches", "branch_id"),
]


def _to_utc_datetime(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if hasattr(value, "year") and hasattr(value, "month") and hasattr(value, "day"):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    return None


def _format_utc(dt_value):
    utc_dt = _to_utc_datetime(dt_value)
    if utc_dt is None:
        return None
    return utc_dt.isoformat().replace("+00:00", "Z")


def check_source_freshness(data_dir=None, sla_hours=None, alerts_dir=None):
    load_env()
    setup_logging()

    try:
        source_dir = (
            Path(data_dir)
            if data_dir is not None
            else Path(get_required_env("DATA_SOURCES_DIR"))
        )
        sla_limit = (
            float(sla_hours)
            if sla_hours is not None
            else float(get_required_env("FRESHNESS_SLA_HOURS"))
        )

        now_utc = datetime.now(timezone.utc)
        now_ts = now_utc.timestamp()
        file_reports = []
        missing_files = []
        stale_files = []
        alerts_emitted = []

        for filename in EXPECTED_SOURCE_FILES:
            csv_path = source_dir / filename
            if not csv_path.is_file():
                missing_files.append(filename)
                file_reports.append(
                    {
                        "file": filename,
                        "path": str(csv_path),
                        "exists": False,
                        "size_bytes": 0,
                        "modified_at_utc": None,
                        "age_hours": None,
                        "status": "MISSING",
                    }
                )
                continue

            stat_info = csv_path.stat()
            mtime_utc = datetime.fromtimestamp(stat_info.st_mtime, tz=timezone.utc)
            age_hours = round(max(0.0, (now_ts - stat_info.st_mtime) / 3600.0), 2)
            is_stale = age_hours > sla_limit
            if is_stale:
                stale_files.append({"file": filename, "age_hours": age_hours})

            file_reports.append(
                {
                    "file": filename,
                    "path": str(csv_path),
                    "exists": True,
                    "size_bytes": stat_info.st_size,
                    "modified_at_utc": mtime_utc.isoformat().replace("+00:00", "Z"),
                    "age_hours": age_hours,
                    "status": "STALE" if is_stale else "FRESH",
                }
            )

        if missing_files:
            alert_path = emit_alert(
                alert_type="SOURCE_DELAY",
                severity="CRITICAL",
                summary=f"Missing required source CSV file(s): {', '.join(missing_files)}",
                task_id="check_source_freshness",
                incident_ref="Incident 4",
                metrics={
                    "data_dir": str(source_dir),
                    "sla_hours": sla_limit,
                    "missing_files": missing_files,
                    "stale_files": stale_files,
                    "files": file_reports,
                },
                recommended_action=(
                    "Verify upstream CSV delivery into DATA_SOURCES_DIR before running Bronze ingestion."
                ),
                alerts_dir=alerts_dir,
            )
            alerts_emitted.append(str(alert_path))

        if stale_files:
            stale_summary = ", ".join(
                f"{item['file']} ({item['age_hours']}h)" for item in stale_files
            )
            alert_path = emit_alert(
                alert_type="SOURCE_DELAY",
                severity="WARNING",
                summary=(
                    f"Source CSV file(s) exceed freshness SLA ({sla_limit}h): {stale_summary}"
                ),
                task_id="check_source_freshness",
                incident_ref="Incident 4",
                metrics={
                    "data_dir": str(source_dir),
                    "sla_hours": sla_limit,
                    "missing_files": missing_files,
                    "stale_files": stale_files,
                    "files": file_reports,
                },
                recommended_action=(
                    "Confirm with upstream data producers whether a new source file drop was delayed."
                ),
                alerts_dir=alerts_dir,
            )
            alerts_emitted.append(str(alert_path))

        overall_status = "CRITICAL" if missing_files else ("WARNING" if stale_files else "OK")
        summary = {
            "check": "source_freshness",
            "checked_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "data_dir": str(source_dir),
            "sla_hours": sla_limit,
            "status": overall_status,
            "files": file_reports,
            "missing_files": missing_files,
            "stale_files": stale_files,
            "alerts_emitted": alerts_emitted,
        }
        logger.info(
            "Completed source freshness check | status=%s | missing=%d | stale=%d",
            overall_status,
            len(missing_files),
            len(stale_files),
        )
        return summary
    except Exception as exc:
        logger.exception("Source freshness check failed: %s", exc)
        raise


def check_schema_drift(db_path=None, raw_schema=None, alerts_dir=None):
    load_env()
    setup_logging()

    try:
        target_db = (
            Path(db_path)
            if db_path is not None
            else Path(get_required_env("DUCKDB_PATH"))
        )
        schema = (
            raw_schema
            if raw_schema is not None
            else get_required_env("DBT_RAW_SCHEMA")
        )

        now_utc = datetime.now(timezone.utc)
        table_reports = []
        drifted_tables = []
        alerts_emitted = []
        has_critical = False
        has_warning = False

        with duckdb.connect(str(target_db), read_only=True) as con:
            audit_rows = con.execute(
                f"""
                SELECT
                    table_name,
                    batch_id,
                    row_count,
                    column_count,
                    schema_hash,
                    columns_json,
                    ingested_at,
                    status
                FROM {schema}._ingestion_audit
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY table_name
                    ORDER BY ingested_at DESC
                ) = 1
                ORDER BY table_name
                """
            ).fetchall()

            for (
                fq_table,
                batch_id,
                row_count,
                column_count,
                baseline_hash,
                columns_json,
                ingested_at,
                audit_status,
            ) in audit_rows:
                short_table = fq_table.split(".", 1)[1] if "." in fq_table else fq_table
                table_exists = con.execute(
                    """
                    SELECT COUNT(*)
                    FROM information_schema.tables
                    WHERE table_schema = ?
                      AND table_name = ?
                    """,
                    [schema, short_table],
                ).fetchone()[0] > 0

                if table_exists:
                    live_cols = [
                        (name, dtype)
                        for name, dtype, *_ in con.execute(
                            f"DESCRIBE {schema}.{short_table}"
                        ).fetchall()
                        if not name.startswith("_")
                    ]
                else:
                    live_cols = []
                live_hash = get_schema_hash(live_cols) if live_cols else "MISSING_TABLE"

                try:
                    parsed_baseline = json.loads(columns_json) if columns_json else []
                except json.JSONDecodeError:
                    parsed_baseline = []
                baseline_cols = [(item[0], item[1]) for item in parsed_baseline if len(item) >= 2]

                baseline_map = {col: dtype for col, dtype in baseline_cols}
                live_map = {col: dtype for col, dtype in live_cols}

                added_cols = [col for col in live_map if col not in baseline_map]
                dropped_cols = [col for col in baseline_map if col not in live_map]
                modified_cols = [
                    {
                        "column": col,
                        "baseline_type": baseline_map[col],
                        "live_type": live_map[col],
                    }
                    for col in baseline_map
                    if col in live_map and baseline_map[col] != live_map[col]
                ]

                if audit_status != "SUCCESS" or not live_cols:
                    drift_severity = "CRITICAL"
                    drift_type = "MISSING_OR_FAILED_TABLE"
                elif live_hash == baseline_hash:
                    drift_severity = None
                    drift_type = "NONE"
                elif dropped_cols or modified_cols:
                    drift_severity = "CRITICAL"
                    drift_type = "BREAKING_SCHEMA_DRIFT"
                else:
                    drift_severity = "WARNING"
                    drift_type = "ADDITIVE_OR_REORDERED_SCHEMA_DRIFT"

                table_entry = {
                    "table_name": fq_table,
                    "batch_id": batch_id,
                    "row_count": row_count,
                    "baseline_column_count": column_count,
                    "live_column_count": len(live_cols),
                    "baseline_schema_hash": baseline_hash,
                    "live_schema_hash": live_hash,
                    "audit_status": audit_status,
                    "ingested_at_utc": _format_utc(ingested_at),
                    "added_columns": added_cols,
                    "dropped_columns": dropped_cols,
                    "modified_columns": modified_cols,
                    "drift_type": drift_type,
                    "status": drift_severity if drift_severity is not None else "MATCHED",
                }
                table_reports.append(table_entry)

                if drift_severity is not None:
                    drifted_tables.append(table_entry)
                    if drift_severity == "CRITICAL":
                        has_critical = True
                    else:
                        has_warning = True

                    alert_path = emit_alert(
                        alert_type="SCHEMA_DRIFT",
                        severity=drift_severity,
                        summary=(
                            f"Schema drift ({drift_type}) detected on {fq_table}: "
                            f"baseline={baseline_hash}, live={live_hash}, "
                            f"added={len(added_cols)}, dropped={len(dropped_cols)}, modified={len(modified_cols)}"
                        ),
                        task_id="check_schema_drift",
                        incident_ref="Incident 3",
                        metrics=table_entry,
                        recommended_action=(
                            "Review source CSV schema contract and update dbt staging models/schema tests before promoting."
                        ),
                        alerts_dir=alerts_dir,
                    )
                    alerts_emitted.append(str(alert_path))

        overall_status = (
            "CRITICAL" if has_critical else ("WARNING" if has_warning else "OK")
        )
        summary = {
            "check": "schema_drift",
            "checked_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "db_path": str(target_db),
            "raw_schema": schema,
            "status": overall_status,
            "tables": table_reports,
            "drifted_tables": drifted_tables,
            "alerts_emitted": alerts_emitted,
        }
        logger.info(
            "Completed schema drift check | status=%s | tables=%d | drifted=%d",
            overall_status,
            len(table_reports),
            len(drifted_tables),
        )
        return summary
    except Exception as exc:
        logger.exception("Schema drift check failed: %s", exc)
        raise


def evaluate_mismatches_and_freshness(db_path=None, alerts_dir=None):
    load_env()
    setup_logging()

    try:
        target_db = (
            Path(db_path)
            if db_path is not None
            else Path(get_required_env("DUCKDB_PATH"))
        )
        raw_schema = get_required_env("DBT_RAW_SCHEMA")
        silver_schema = get_required_env("DBT_SILVER_SCHEMA")
        gold_schema = get_required_env("DBT_GOLD_SCHEMA")
        mart_schema = get_required_env("DBT_MART_SCHEMA")
        snapshot_schema = get_required_env("DBT_SNAPSHOT_SCHEMA")
        sla_hours = float(get_required_env("FRESHNESS_SLA_HOURS"))

        now_utc = datetime.now(timezone.utc)
        alerts_emitted = []
        has_critical = False
        has_warning = False

        with duckdb.connect(str(target_db), read_only=True) as con:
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
                    reconciliation_status
                FROM {mart_schema}.mart_dq_reconciliation_audit
                ORDER BY entity_name
                """
            ).fetchall()

            reconciliation = []
            variance_issues = []
            for row in recon_rows:
                entry = {
                    "entity_name": row[0],
                    "bronze_row_count": int(row[1]),
                    "silver_clean_row_count": int(row[2]),
                    "quarantine_row_count": int(row[3]),
                    "mismatch_snapshot_row_count": int(row[4]),
                    "gold_row_count": int(row[5]),
                    "gold_unknown_member_count": int(row[6]),
                    "bronze_to_silver_variance": int(row[7]),
                    "silver_to_gold_variance": int(row[8]),
                    "reconciliation_status": row[9],
                }
                reconciliation.append(entry)
                if (
                    entry["bronze_to_silver_variance"] != 0
                    or entry["silver_to_gold_variance"] != 0
                    or entry["reconciliation_status"] != "RECONCILED"
                ):
                    variance_issues.append(entry)

            quarantine_rows = con.execute(
                f"""
                SELECT source_table, quarantine_reason, COUNT(*) AS record_count
                FROM {silver_schema}.quarantine_records
                GROUP BY source_table, quarantine_reason
                ORDER BY source_table, quarantine_reason
                """
            ).fetchall()
            quarantine_breakdown = [
                {
                    "source_table": row[0],
                    "quarantine_reason": row[1],
                    "record_count": int(row[2]),
                }
                for row in quarantine_rows
            ]
            quarantine_total = sum(item["record_count"] for item in quarantine_breakdown)

            snapshot_summary = {}
            snapshot_active_total = 0
            sample_pks = {}

            for snap_table, pk_col in SNAPSHOT_TABLES:
                fq_snap = f"{snapshot_schema}.{snap_table}"
                active_count = int(
                    con.execute(
                        f"SELECT COUNT(*) FROM {fq_snap} WHERE dbt_valid_to IS NULL"
                    ).fetchone()[0]
                )
                category_rows = con.execute(
                    f"""
                    SELECT mismatch_category, mismatch_reason, COUNT(*) AS active_count
                    FROM {fq_snap}
                    WHERE dbt_valid_to IS NULL
                    GROUP BY mismatch_category, mismatch_reason
                    ORDER BY active_count DESC, mismatch_category, mismatch_reason
                    """
                ).fetchall()
                pk_rows = con.execute(
                    f"""
                    SELECT DISTINCT {pk_col}
                    FROM {fq_snap}
                    WHERE dbt_valid_to IS NULL
                    ORDER BY {pk_col}
                    LIMIT 5
                    """
                ).fetchall()
                latest_valid_from = con.execute(
                    f"SELECT MAX(dbt_valid_from) FROM {fq_snap} WHERE dbt_valid_to IS NULL"
                ).fetchone()[0]

                pk_samples = [str(row[0]) for row in pk_rows if row[0] is not None]
                sample_pks[snap_table] = pk_samples
                snapshot_active_total += active_count
                snapshot_summary[snap_table] = {
                    "active_count": active_count,
                    "latest_valid_from_utc": _format_utc(latest_valid_from),
                    "sample_pks": pk_samples,
                    "breakdown": [
                        {
                            "mismatch_category": r[0],
                            "mismatch_reason": r[1],
                            "active_count": int(r[2]),
                        }
                        for r in category_rows
                    ],
                }

            freshness_row = con.execute(
                f"""
                SELECT
                    COUNT(*) AS row_count,
                    MAX(transaction_date) AS max_transaction_date,
                    MAX(updated_at) AS max_updated_at,
                    MAX(_ingested_at) AS max_ingested_at
                FROM {gold_schema}.fct_transactions
                """
            ).fetchone()

        if variance_issues:
            has_critical = True
            alert_path = emit_alert(
                alert_type="PIPELINE_FAILURE",
                severity="CRITICAL",
                summary=(
                    f"Medallion reconciliation variance detected in {len(variance_issues)} entity/entities: "
                    f"{', '.join(v['entity_name'] for v in variance_issues)}"
                ),
                task_id="evaluate_alerts_and_mismatches",
                incident_ref="Incident 2",
                metrics={
                    "raw_schema": raw_schema,
                    "mart_schema": mart_schema,
                    "variance_issues": variance_issues,
                    "reconciliation": reconciliation,
                },
                recommended_action=(
                    "Halt downstream BI publication and audit Bronze->Silver->Gold joins and quarantine filters."
                ),
                alerts_dir=alerts_dir,
            )
            alerts_emitted.append(str(alert_path))

        if quarantine_total > 0 or snapshot_active_total > 0:
            has_warning = True
            alert_path = emit_alert(
                alert_type="MISMATCHED_DATA_DETECTED",
                severity="WARNING",
                summary=(
                    f"Detected {quarantine_total} quarantined record(s) and "
                    f"{snapshot_active_total} active SCD2 mismatched record(s) across Bronze/Silver/Snapshots."
                ),
                task_id="evaluate_alerts_and_mismatches",
                incident_ref="Incidents 1 & 2",
                metrics={
                    "quarantine_total": quarantine_total,
                    "quarantine_breakdown": quarantine_breakdown,
                    "snapshot_active_total": snapshot_active_total,
                    "snapshot_summary": snapshot_summary,
                    "sample_pks": sample_pks,
                },
                recommended_action=(
                    "Inspect silver.quarantine_records and snapshots.snap_mismatched_* for root-cause remediation with upstream owners."
                ),
                alerts_dir=alerts_dir,
            )
            alerts_emitted.append(str(alert_path))

        fct_row_count = int(freshness_row[0]) if freshness_row and freshness_row[0] is not None else 0
        max_tx_utc = _to_utc_datetime(freshness_row[1]) if freshness_row else None
        max_updated_utc = _to_utc_datetime(freshness_row[2]) if freshness_row else None
        max_ingested_utc = _to_utc_datetime(freshness_row[3]) if freshness_row else None

        ingestion_vs_tx_lag_hours = (
            round((max_ingested_utc - max_tx_utc).total_seconds() / 3600.0, 2)
            if max_ingested_utc is not None and max_tx_utc is not None
            else None
        )
        current_vs_tx_lag_hours = (
            round((now_utc - max_tx_utc).total_seconds() / 3600.0, 2)
            if max_tx_utc is not None
            else None
        )
        current_vs_ingestion_lag_hours = (
            round((now_utc - max_ingested_utc).total_seconds() / 3600.0, 2)
            if max_ingested_utc is not None
            else None
        )

        freshness_breached = False
        freshness_severity = "OK"
        if fct_row_count == 0 or max_tx_utc is None or max_ingested_utc is None:
            freshness_breached = True
            freshness_severity = "CRITICAL"
        elif (
            (ingestion_vs_tx_lag_hours is not None and ingestion_vs_tx_lag_hours > sla_hours)
            or (current_vs_tx_lag_hours is not None and current_vs_tx_lag_hours > sla_hours)
        ):
            freshness_breached = True
            if (
                current_vs_ingestion_lag_hours is not None
                and current_vs_ingestion_lag_hours > sla_hours * 2.0
            ):
                freshness_severity = "CRITICAL"
            else:
                freshness_severity = "WARNING"

        freshness_metrics = {
            "fct_transactions_row_count": fct_row_count,
            "max_transaction_date_utc": _format_utc(max_tx_utc),
            "max_updated_at_utc": _format_utc(max_updated_utc),
            "max_ingested_at_utc": _format_utc(max_ingested_utc),
            "evaluated_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "sla_hours": sla_hours,
            "ingestion_vs_tx_lag_hours": ingestion_vs_tx_lag_hours,
            "current_vs_tx_lag_hours": current_vs_tx_lag_hours,
            "current_vs_ingestion_lag_hours": current_vs_ingestion_lag_hours,
            "breached": freshness_breached,
            "status": freshness_severity,
        }

        if freshness_breached:
            if freshness_severity == "CRITICAL":
                has_critical = True
            else:
                has_warning = True

            alert_path = emit_alert(
                alert_type="DATA_FRESHNESS_BREACH",
                severity=freshness_severity,
                summary=(
                    f"Gold fct_transactions freshness lag exceeds SLA ({sla_hours}h): "
                    f"ingestion_vs_tx={ingestion_vs_tx_lag_hours}h, "
                    f"current_vs_tx={current_vs_tx_lag_hours}h, "
                    f"current_vs_ingestion={current_vs_ingestion_lag_hours}h"
                ),
                task_id="evaluate_alerts_and_mismatches",
                incident_ref="Incident 4",
                metrics=freshness_metrics,
                recommended_action=(
                    "Verify source transaction feed recency and schedule status; re-run ingestion if late data arrived."
                ),
                alerts_dir=alerts_dir,
            )
            alerts_emitted.append(str(alert_path))

        overall_status = (
            "CRITICAL" if has_critical else ("WARNING" if has_warning else "OK")
        )
        summary = {
            "check": "mismatches_and_freshness",
            "checked_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "db_path": str(target_db),
            "sla_hours": sla_hours,
            "status": overall_status,
            "reconciliation": reconciliation,
            "reconciliation_variances": variance_issues,
            "quarantine_total": quarantine_total,
            "quarantine_breakdown": quarantine_breakdown,
            "snapshot_active_total": snapshot_active_total,
            "snapshot_summary": snapshot_summary,
            "sample_pks": sample_pks,
            "freshness": freshness_metrics,
            "alerts_emitted": alerts_emitted,
        }
        logger.info(
            "Completed mismatches & freshness check | status=%s | variances=%d | quarantine=%d | snapshots=%d | freshness=%s",
            overall_status,
            len(variance_issues),
            quarantine_total,
            snapshot_active_total,
            freshness_severity,
        )
        return summary
    except Exception as exc:
        logger.exception("Mismatches and freshness evaluation failed: %s", exc)
        raise


def run_monitoring_checks(check_mode="all", alerts_dir=None):
    load_env()
    setup_logging()

    results = {}
    try:
        if check_mode in ("source", "all"):
            results["source"] = check_source_freshness(alerts_dir=alerts_dir)
        if check_mode in ("schema", "all"):
            results["schema"] = check_schema_drift(alerts_dir=alerts_dir)
        if check_mode in ("mismatches", "all"):
            results["mismatches"] = evaluate_mismatches_and_freshness(alerts_dir=alerts_dir)
        return results
    except Exception as exc:
        logger.exception("Monitoring check runner failed (mode=%s): %s", check_mode, exc)
        raise


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run AID DuckDB operational monitoring checks."
    )
    parser.add_argument(
        "--check",
        choices=["source", "schema", "mismatches", "all"],
        default="all",
        help="Which monitoring check to execute.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    try:
        cli_args = parse_args()
        check_results = run_monitoring_checks(check_mode=cli_args.check)

        should_fail = False
        if "source" in check_results and check_results["source"]["missing_files"]:
            should_fail = True
        if "schema" in check_results and check_results["schema"]["status"] == "CRITICAL":
            should_fail = True
        if "mismatches" in check_results and check_results["mismatches"]["reconciliation_variances"]:
            should_fail = True

        if should_fail:
            logger.error("Monitoring check '%s' detected CRITICAL blocking violation.", cli_args.check)
            sys.exit(1)
    except Exception:
        logger.exception("Fatal error executing monitoring checks.")
        sys.exit(1)
