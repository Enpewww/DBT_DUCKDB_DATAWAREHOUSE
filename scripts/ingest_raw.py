"""Load raw CSV files from data_sources/ into DuckDB (Bronze layer)."""

import csv
import hashlib
import json
import logging
import os
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
import duckdb
import openpyxl
try:
    from scripts.alerting import emit_alert
    from scripts.env_loader import load_env
    from scripts.logger import setup_logging
except ImportError:
    from alerting import emit_alert
    from env_loader import load_env
    from logger import setup_logging

logger = logging.getLogger(__name__)

TABLES = ["customers", "transactions", "branches"]


def get_schema_hash(columns):
    return hashlib.sha256(json.dumps(columns).encode()).hexdigest()[:16]


def require_env_value(var_name, value):
    if value is None or not str(value).strip():
        raise ValueError(f"Missing required .env variable: {var_name}")
    return str(value).strip()


def format_excel_cell(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        if (
            value.hour == 0
            and value.minute == 0
            and value.second == 0
            and value.microsecond == 0
        ):
            return value.strftime("%Y-%m-%d")
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    return value


def find_latest_matching_excel(search_dirs):
    seen_dirs = set()
    newest_path = None
    newest_mtime = None
    newest_sheet_map = None

    try:
        import xlrd  # noqa: F401
        has_xlrd = True
    except ImportError:
        has_xlrd = False

    for raw_dir in search_dirs:
        dir_path = Path(raw_dir).resolve()
        if dir_path in seen_dirs or not dir_path.is_dir():
            continue
        seen_dirs.add(dir_path)

        try:
            entries = sorted(dir_path.iterdir(), key=lambda entry: entry.name)
        except OSError as exc:
            logger.warning(
                "Could not list directory %s while scanning for Excel workbooks: %s",
                dir_path,
                exc,
            )
            continue

        for entry in entries:
            if not entry.is_file() or entry.name.startswith("~$"):
                continue

            suffix = entry.suffix.lower()
            if suffix == ".xls":
                if not has_xlrd:
                    logger.warning(
                        "Skipping legacy .xls workbook %s because xlrd is not installed; convert to .xlsx.",
                        entry,
                    )
                else:
                    logger.warning(
                        "Skipping legacy .xls workbook %s; only .xlsx workbooks are supported.",
                        entry,
                    )
                continue

            if suffix != ".xlsx":
                continue

            wb = None
            try:
                wb = openpyxl.load_workbook(entry, read_only=True, data_only=True)
                lower_sheets = {name.strip().lower(): name for name in wb.sheetnames}
            except Exception as exc:
                logger.warning("Skipping unreadable Excel workbook %s: %s", entry, exc)
                continue
            finally:
                if wb is not None:
                    try:
                        wb.close()
                    except Exception:
                        pass

            if not all(table in lower_sheets for table in TABLES):
                continue

            try:
                mtime = entry.stat().st_mtime
            except OSError as exc:
                logger.warning("Could not stat Excel workbook %s: %s", entry, exc)
                continue

            if newest_mtime is None or mtime > newest_mtime:
                newest_path = entry
                newest_mtime = mtime
                newest_sheet_map = {table: lower_sheets[table] for table in TABLES}

    return newest_path, newest_sheet_map


def sync_excel_to_csv(data_dir):
    resolved_data_dir = Path(data_dir).resolve()
    newest_xlsx, sheet_name_map = find_latest_matching_excel(
        [resolved_data_dir, resolved_data_dir.parent]
    )
    if newest_xlsx is None:
        logger.info(
            "No matching Excel workbook found in %s or %s; proceeding with existing CSVs.",
            resolved_data_dir,
            resolved_data_dir.parent,
        )
        return None

    target_csvs = [resolved_data_dir / f"{table}.csv" for table in TABLES]
    xlsx_mtime = newest_xlsx.stat().st_mtime
    if all(csv_path.is_file() for csv_path in target_csvs):
        oldest_csv_mtime = min(csv_path.stat().st_mtime for csv_path in target_csvs)
        if xlsx_mtime <= oldest_csv_mtime:
            logger.info(
                "Excel source %s unchanged since last CSV export; skipping re-extraction.",
                newest_xlsx.name,
            )
            return None

    resolved_data_dir.mkdir(parents=True, exist_ok=True)
    tmp_paths = {table: resolved_data_dir / f"{table}.csv.tmp" for table in TABLES}
    row_counts = {}
    wb = None

    try:
        wb = openpyxl.load_workbook(newest_xlsx, read_only=True, data_only=True)
        for table in TABLES:
            sheet_name = sheet_name_map[table]
            ws = wb[sheet_name]
            tmp_path = tmp_paths[table]

            header = None
            data_rows = 0
            with open(tmp_path, mode="w", encoding="utf-8", newline="") as csv_file:
                writer = csv.writer(csv_file)
                for raw_row in ws.iter_rows(values_only=True):
                    if raw_row is None or all(cell is None for cell in raw_row):
                        continue
                    if header is None:
                        header = list(raw_row)
                        while header and (
                            header[-1] is None or str(header[-1]).strip() == ""
                        ):
                            header.pop()
                        if not header or any(
                            cell is None or str(cell).strip() == "" for cell in header
                        ):
                            raise ValueError(
                                f"Worksheet '{sheet_name}' in {newest_xlsx.name} has an invalid or empty header."
                            )
                        writer.writerow([format_excel_cell(cell) for cell in header])
                        continue

                    row_values = list(raw_row[: len(header)])
                    if len(row_values) < len(header):
                        row_values.extend([None] * (len(header) - len(row_values)))
                    if all(cell is None for cell in row_values):
                        continue
                    writer.writerow([format_excel_cell(cell) for cell in row_values])
                    data_rows += 1

            if header is None or data_rows < 1:
                raise ValueError(
                    f"Worksheet '{sheet_name}' in {newest_xlsx.name} must contain a header and at least 1 data row."
                )
            row_counts[table] = data_rows

        wb.close()
        wb = None

        for table in TABLES:
            final_csv_path = resolved_data_dir / f"{table}.csv"
            os.replace(tmp_paths[table], final_csv_path)
            if final_csv_path.stat().st_mtime < xlsx_mtime:
                os.utime(final_csv_path, (xlsx_mtime, xlsx_mtime))

        logger.info(
            "Synced Excel workbook %s -> %s (%s)",
            newest_xlsx.name,
            resolved_data_dir,
            ", ".join(f"{table}={row_counts[table]:,} rows" for table in TABLES),
        )
        return newest_xlsx
    except Exception:
        if wb is not None:
            try:
                wb.close()
            except Exception:
                pass
        for tmp_path in tmp_paths.values():
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError as cleanup_exc:
                    logger.warning("Could not remove temp file %s: %s", tmp_path, cleanup_exc)
        raise


def ingest_raw(db_path=None, data_dir=None, raw_schema=None, alerts_dir=None):
    load_env()
    setup_logging()

    target_db = Path(
        db_path
        if db_path is not None
        else require_env_value("DUCKDB_PATH", os.getenv("DUCKDB_PATH"))
    )
    source_dir = Path(
        data_dir
        if data_dir is not None
        else require_env_value("DATA_SOURCES_DIR", os.getenv("DATA_SOURCES_DIR"))
    )
    schema = (
        raw_schema
        if raw_schema is not None
        else require_env_value("DBT_RAW_SCHEMA", os.getenv("DBT_RAW_SCHEMA"))
    )

    resolved_data_dir = source_dir.resolve()
    now = datetime.now(timezone.utc)
    batch_id = f"batch_{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    logger.info("Starting Bronze raw ingestion (batch_id=%s, schema=%s)", batch_id, schema)

    try:
        sync_excel_to_csv(resolved_data_dir)
        with duckdb.connect(str(target_db)) as con:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS {schema}._ingestion_audit (
                    batch_id     VARCHAR,
                    table_name   VARCHAR,
                    source_file  VARCHAR,
                    row_count    BIGINT,
                    column_count INTEGER,
                    schema_hash  VARCHAR,
                    columns_json VARCHAR,
                    ingested_at  TIMESTAMPTZ,
                    status       VARCHAR
                );
            """)

            for table in TABLES:
                csv_path = source_dir / f"{table}.csv"
                try:
                    if not csv_path.exists():
                        raise FileNotFoundError(f"Missing CSV: {csv_path}")

                    con.execute(f"""
                        CREATE OR REPLACE TABLE {schema}.{table} AS
                        SELECT
                            src.*,
                            ROW_NUMBER() OVER () AS _row_num,
                            '{csv_path.name}' AS _source_file,
                            '{batch_id}' AS _batch_id,
                            TIMESTAMPTZ '{now.isoformat()}' AS _ingested_at
                        FROM read_csv_auto('{csv_path}', header=true, union_by_name=true) AS src;
                    """)

                    row_count = con.execute(f"SELECT COUNT(*) FROM {schema}.{table}").fetchone()[0]
                    cols = [
                        (name, dtype)
                        for name, dtype, *_ in con.execute(f"DESCRIBE {schema}.{table}").fetchall()
                        if not name.startswith("_")
                    ]
                    schema_hash = get_schema_hash(cols)

                    con.execute(
                        f"INSERT INTO {schema}._ingestion_audit VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);",
                        [
                            batch_id,
                            f"{schema}.{table}",
                            csv_path.name,
                            row_count,
                            len(cols),
                            schema_hash,
                            json.dumps(cols),
                            now,
                            "SUCCESS",
                        ],
                    )
                    logger.info(
                        "Ingested %s.%s | rows=%s | cols=%d | schema_hash=%s",
                        schema,
                        table,
                        f"{row_count:,}",
                        len(cols),
                        schema_hash,
                    )
                except (FileNotFoundError, duckdb.Error, OSError) as exc:
                    logger.exception("Failed ingesting %s.%s from %s: %s", schema, table, csv_path, exc)
                    try:
                        con.execute(
                            f"INSERT INTO {schema}._ingestion_audit VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);",
                            [batch_id, f"{schema}.{table}", csv_path.name, 0, 0, "ERROR", "[]", now, "FAILED"],
                        )
                    except duckdb.Error:
                        logger.warning("Could not write FAILED audit entry for %s.%s", schema, table)
                    raise
    except Exception as exc:
        logger.error("Bronze raw ingestion aborted (batch_id=%s): %s", batch_id, exc)
        try:
            emit_alert(
                alert_type="JOB_FAILURE",
                severity="CRITICAL",
                summary=f"Bronze raw ingestion failed for batch {batch_id}: {exc}",
                task_id="ingest_bronze_raw",
                incident_ref="Incident 1",
                metrics={
                    "batch_id": batch_id,
                    "db_path": str(target_db),
                    "data_dir": str(source_dir),
                    "raw_schema": schema,
                    "error_type": type(exc).__name__,
                },
                recommended_action=(
                    "Verify CSV source files and DuckDB lock/permissions, then re-run scripts/ingest_raw.py."
                ),
                alerts_dir=alerts_dir,
            )
        except Exception as alert_exc:
            logger.warning("Could not emit JOB_FAILURE alert for batch %s: %s", batch_id, alert_exc)
        raise

    logger.info("Bronze raw ingestion completed -> %s (batch_id=%s)", target_db, batch_id)
    return batch_id


if __name__ == "__main__":
    try:
        ingest_raw()
    except Exception:
        logger.exception("Fatal error during Bronze raw ingestion.")
        sys.exit(1)
