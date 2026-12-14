"""Unit tests for .env configuration loading, logging hygiene, and Bronze raw ingestion."""

import ast
import csv
import json
import logging
import os
import re
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
import duckdb
import openpyxl
from scripts.env_loader import get_required_env, load_env
from scripts.ingest_raw import get_schema_hash, ingest_raw
from scripts.logger import setup_logging

load_env()
setup_logging()

logger = logging.getLogger(__name__)

FORBIDDEN_PATH_HELPERS = {
    "PROJECT_ROOT",
    "resolve_path",
    "resolve_project_path",
}

EXPECTED_ENV_KEYS = [
    "DUCKDB_PATH",
    "DATA_SOURCES_DIR",
    "DBT_PROJECT_DIR",
    "DBT_PROFILES_DIR",
    "DBT_TARGET",
    "DBT_RAW_SCHEMA",
    "DBT_SILVER_SCHEMA",
    "DBT_GOLD_SCHEMA",
    "DBT_MART_SCHEMA",
    "DBT_SNAPSHOT_SCHEMA",
    "INCREMENTAL_LOOKBACK_DAYS",
    "PIPELINE_ENV",
    "LOG_LEVEL",
    "ALERT_WEBHOOK_URL",
    "SOURCE_API_SECRET",
    "VALIDATION_HTML_DIR",
    "ALERTS_DIR",
    "FRESHNESS_SLA_HOURS",
    "DOCKERHUB_NAMESPACE",
    "DOCKERHUB_REPOSITORY",
    "IMAGE_TAG",
    "POSTGRES_CONN_USERNAME",
    "POSTGRES_CONN_PASSWORD",
    "POSTGRES_CONN_HOST",
    "POSTGRES_CONN_PORT",
    "POSTGRES_PORT",
    "METADATA_DATABASE_NAME",
    "METADATA_DATABASE_USERNAME",
    "METADATA_DATABASE_PASSWORD",
    "AIRFLOW_UID",
    "AIRFLOW_WEBSERVER_PORT",
    "AIRFLOW_WWW_USER_USERNAME",
    "AIRFLOW_WWW_USER_PASSWORD",
    "FERNET_KEY",
]

REMOVED_ENV_PREFIXES = (
    "CELERY_BACKEND_",
    "ELT_DATABASE_",
)

EXPECTED_ROW_COUNTS = {
    "customers": 7100,
    "transactions": 12300,
    "branches": 30,
}

EXPECTED_LINEAGE_COLUMNS = [
    "_row_num",
    "_source_file",
    "_batch_id",
    "_ingested_at",
]


def parse_env_keys(file_path):
    keys = []
    for raw_line in Path(file_path).read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key = line.split("=", 1)[0].strip()
        if key:
            keys.append(key)
    return keys


def find_function_type_hints(file_path):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    violations = []

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.returns is not None:
                violations.append(f"{node.name}: return annotation on line {node.lineno}")
            all_args = (
                list(node.args.posonlyargs)
                + list(node.args.args)
                + list(node.args.kwonlyargs)
            )
            if node.args.vararg is not None:
                all_args.append(node.args.vararg)
            if node.args.kwarg is not None:
                all_args.append(node.args.kwarg)
            for arg in all_args:
                if arg.annotation is not None:
                    violations.append(
                        f"{node.name}({arg.arg}): parameter annotation on line {node.lineno}"
                    )
    return violations


def find_print_calls(file_path):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    violations = []

    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "print"
        ):
            violations.append(f"print() call on line {node.lineno}")
    return violations


def inspect_logging_usage(file_path):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    imports_logging = False
    defines_logger = False

    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "logging":
                    imports_logging = True
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "logger":
                    defines_logger = True

    return imports_logging, defines_logger


def has_try_except(file_path):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    return any(isinstance(node, ast.Try) and len(node.handlers) > 0 for node in ast.walk(tree))


def find_forbidden_path_helpers(file_path):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    violations = []

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name in FORBIDDEN_PATH_HELPERS:
                violations.append(
                    f"Forbidden function {node.name}() defined on line {node.lineno}"
                )
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in FORBIDDEN_PATH_HELPERS:
                    violations.append(
                        f"Forbidden constant {target.id} defined on line {node.lineno}"
                    )
        elif isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.target.id in FORBIDDEN_PATH_HELPERS:
                violations.append(
                    f"Forbidden constant {node.target.id} defined on line {node.lineno}"
                )
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name in FORBIDDEN_PATH_HELPERS:
                    violations.append(
                        f"Forbidden import {alias.name} on line {node.lineno}"
                    )
    return violations


def find_getenv_violations(file_path, valid_env_keys):
    source = Path(file_path).read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(file_path))
    violations = []

    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "getenv"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "os"
        ):
            if len(node.args) != 1 or len(node.keywords) != 0:
                violations.append(
                    f"os.getenv() on line {node.lineno} must take exactly 1 positional argument (no fallback default)"
                )
                continue
            first_arg = node.args[0]
            if isinstance(first_arg, ast.Constant) and isinstance(first_arg.value, str):
                if first_arg.value not in valid_env_keys:
                    violations.append(
                        f"os.getenv({first_arg.value!r}) on line {node.lineno} is not defined in .env"
                    )
    return violations


def find_dbt_env_var_violations(file_path, valid_env_keys):
    text = Path(file_path).read_text(encoding="utf-8")
    violations = []
    for match in re.finditer(r"env_var\(([^)]*)\)", text):
        inner = match.group(1).strip()
        parts = [part.strip() for part in inner.split(",")]
        if len(parts) != 1:
            violations.append(
                f"{Path(file_path).name}: env_var({inner}) must not define a fallback default"
            )
            continue
        key = parts[0].strip("'\"")
        if key not in valid_env_keys:
            violations.append(
                f"{Path(file_path).name}: env_var({inner}) references unknown key '{key}' not in .env"
            )
    return violations


class TestEnvAndIngestion(unittest.TestCase):
    """Verify .env config, logging/code hygiene, and isolated Bronze ingestion."""

    def test_env_files_and_gitignore_exist(self):
        env_file = Path(".env")
        gitignore_file = Path(".gitignore")

        self.assertTrue(env_file.is_file(), ".env file must exist at project root")
        self.assertTrue(
            gitignore_file.is_file(), ".gitignore file must exist at project root"
        )

        gitignore_lines = [
            line.strip()
            for line in gitignore_file.read_text(encoding="utf-8").splitlines()
        ]
        self.assertIn(".env", gitignore_lines, ".gitignore must exclude .env")

        env_keys = set(parse_env_keys(env_file))
        for key in EXPECTED_ENV_KEYS:
            self.assertIn(key, env_keys, f"{key} missing from .env")
        for key in env_keys:
            for removed_prefix in REMOVED_ENV_PREFIXES:
                self.assertFalse(
                    key.startswith(removed_prefix),
                    f"Removed legacy key '{key}' must not remain in .env",
                )
        self.assertEqual(os.getenv("LOG_LEVEL"), "INFO")
        logger.info("Verified %d required keys in .env (LOG_LEVEL=%s) and .gitignore.", len(env_keys), os.getenv("LOG_LEVEL"))

    def test_env_loader_populates_os_environ(self):
        loaded = load_env()
        self.assertIsInstance(loaded, dict)
        self.assertNotIn(
            "DBT_DUCKDB_ABS_PATH",
            loaded,
            "env_loader must not synthesize undocumented DBT_DUCKDB_ABS_PATH",
        )

        for key in EXPECTED_ENV_KEYS:
            value = os.getenv(key)
            self.assertIsNotNone(value, f"os.getenv({key!r}) returned None")
            self.assertNotEqual(value.strip(), "", f"os.getenv({key!r}) is empty")
            self.assertEqual(get_required_env(key), value.strip())

        with self.assertRaises(ValueError):
            get_required_env("__AID_NONEXISTENT_TEST_ENV_KEY__")

        lookback_days = int(os.getenv("INCREMENTAL_LOOKBACK_DAYS"))
        self.assertGreaterEqual(lookback_days, 1)
        freshness_sla_hours = float(os.getenv("FRESHNESS_SLA_HOURS"))
        self.assertGreater(freshness_sla_hours, 0)
        airflow_port = int(os.getenv("AIRFLOW_WEBSERVER_PORT"))
        self.assertEqual(airflow_port, 8080)
        postgres_port = int(os.getenv("POSTGRES_PORT"))
        self.assertEqual(postgres_port, 5433)

        root_before = len(setup_logging().handlers)
        root_after = len(setup_logging().handlers)
        self.assertEqual(root_before, root_after, "setup_logging() must not duplicate handlers")
        logger.info("Verified os.getenv() population and idempotent logging setup.")

    def test_load_env_from_scripts_subdirectory(self):
        original_cwd = Path.cwd().resolve()
        scripts_dir = original_cwd / "scripts"
        original_log_level = os.environ.pop("LOG_LEVEL", None)

        try:
            os.chdir(scripts_dir)
            self.assertEqual(Path.cwd().resolve(), scripts_dir)
            self.assertIsNone(os.getenv("LOG_LEVEL"))

            missing_loaded = load_env("nonexistent_custom.env")
            self.assertEqual(missing_loaded, {})
            self.assertEqual(
                Path.cwd().resolve(),
                scripts_dir,
                "Explicit missing env_path must not change working directory",
            )

            loaded = load_env()
            self.assertIn("LOG_LEVEL", loaded)
            self.assertEqual(os.getenv("LOG_LEVEL"), "INFO")
            self.assertEqual(
                Path.cwd().resolve(),
                original_cwd,
                "Default load_env() from scripts/ must switch cwd to repo root",
            )
        finally:
            os.chdir(original_cwd)
            if original_log_level is not None:
                os.environ["LOG_LEVEL"] = original_log_level

        logger.info("Verified load_env() resolves repo .env and cwd when invoked from scripts/.")

    def test_python_modules_use_logging_without_type_hints_or_prints(self):
        ingest_path = Path("scripts") / "ingest_raw.py"
        logger_path = Path("scripts") / "logger.py"
        env_keys = set(parse_env_keys(Path(".env")))

        ingest_source = ingest_path.read_text(encoding="utf-8")
        self.assertIn("load_env()", ingest_source, "ingest_raw.py must call load_env()")
        self.assertIn("os.getenv(", ingest_source, "ingest_raw.py must read config via os.getenv()")
        self.assertIn('os.getenv("DUCKDB_PATH")', ingest_source)
        self.assertIn('os.getenv("DATA_SOURCES_DIR")', ingest_source)
        self.assertIn('os.getenv("DBT_RAW_SCHEMA")', ingest_source)

        logger_source = logger_path.read_text(encoding="utf-8")
        self.assertIn('os.getenv("LOG_LEVEL")', logger_source)

        dag_path = Path("dags") / "aid_elt_pipeline_dag.py"
        self.assertTrue(dag_path.is_file(), "dags/aid_elt_pipeline_dag.py must exist")

        target_dirs = [Path("scripts"), Path("unit_test"), Path("dags")]
        checked_files = []
        for directory in target_dirs:
            for py_path in sorted(directory.glob("*.py")):
                if py_path.name == "__init__.py":
                    continue
                checked_files.append(py_path)

                imports_logging, defines_logger = inspect_logging_usage(py_path)
                self.assertTrue(
                    imports_logging,
                    f"{py_path} must import logging",
                )
                self.assertTrue(
                    defines_logger,
                    f"{py_path} must define module-level logger",
                )

                hint_violations = find_function_type_hints(py_path)
                self.assertEqual(
                    hint_violations,
                    [],
                    f"Unexpected function type hints in {py_path.name}: {hint_violations}",
                )

                print_violations = find_print_calls(py_path)
                self.assertEqual(
                    print_violations,
                    [],
                    f"Unexpected print() calls in {py_path.name}: {print_violations}",
                )

                getenv_violations = find_getenv_violations(py_path, env_keys)
                self.assertEqual(
                    getenv_violations,
                    [],
                    f"Invalid os.getenv() usage in {py_path.name}: {getenv_violations}",
                )

                path_helper_violations = find_forbidden_path_helpers(py_path)
                self.assertEqual(
                    path_helper_violations,
                    [],
                    f"Forbidden path helpers in {py_path}: {path_helper_violations}",
                )

                if directory.name in ("scripts", "dags"):
                    self.assertTrue(
                        has_try_except(py_path),
                        f"{py_path} must include try/except error handling",
                    )

        dbt_project_dir = Path(os.getenv("DBT_PROJECT_DIR"))
        dbt_profiles_dir = Path(os.getenv("DBT_PROFILES_DIR"))
        dbt_yaml_files = [
            dbt_profiles_dir / "profiles.yml",
            dbt_project_dir / "dbt_project.yml",
            dbt_project_dir / "models" / "data_sources.yml",
        ]
        for yaml_path in dbt_yaml_files:
            dbt_env_violations = find_dbt_env_var_violations(yaml_path, env_keys)
            self.assertEqual(
                dbt_env_violations,
                [],
                f"Invalid env_var() usage in {yaml_path}: {dbt_env_violations}",
            )

        self.assertGreaterEqual(len(checked_files), 10)
        logger.info(
            "Verified logging, strict os.getenv()/env_var(), 0 type hints, and 0 print() calls across %d Python modules.",
            len(checked_files),
        )

    def test_isolated_raw_ingestion_counts_lineage_and_audit_hashes(self):
        raw_schema = os.getenv("DBT_RAW_SCHEMA")
        data_sources_dir = os.getenv("DATA_SOURCES_DIR")
        dwh_path = Path(os.getenv("DUCKDB_PATH"))
        self.assertTrue(raw_schema)
        self.assertTrue(data_sources_dir)

        with duckdb.connect(str(dwh_path), read_only=True) as dwh_con:
            dwh_hashes = dict(
                dwh_con.execute(
                    f"""
                    SELECT table_name, schema_hash
                    FROM {raw_schema}._ingestion_audit
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY table_name
                        ORDER BY ingested_at DESC
                    ) = 1
                    """
                ).fetchall()
            )

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_db = Path(tmp_dir) / "test_isolated_raw.dwh"
            tmp_alerts_dir = Path(tmp_dir) / "alerts"
            batch_id = ingest_raw(
                db_path=str(tmp_db),
                data_dir=data_sources_dir,
                raw_schema=raw_schema,
                alerts_dir=str(tmp_alerts_dir),
            )
            self.assertTrue(batch_id.startswith("batch_"))
            self.assertTrue(tmp_db.is_file())
            self.assertFalse(
                tmp_alerts_dir.exists(),
                "Successful isolated ingestion must not emit failure alerts",
            )

            with duckdb.connect(str(tmp_db), read_only=True) as con:
                audit_rows = con.execute(
                    f"""
                    SELECT table_name, source_file, row_count, column_count,
                           schema_hash, columns_json, status
                    FROM {raw_schema}._ingestion_audit
                    WHERE batch_id = ?
                    """,
                    [batch_id],
                ).fetchall()

                self.assertEqual(len(audit_rows), len(EXPECTED_ROW_COUNTS))
                audit_by_table = {row[0]: row for row in audit_rows}

                for table, expected_count in EXPECTED_ROW_COUNTS.items():
                    fq_table = f"{raw_schema}.{table}"
                    actual_count = con.execute(
                        f"SELECT COUNT(*) FROM {fq_table}"
                    ).fetchone()[0]
                    self.assertEqual(
                        actual_count,
                        expected_count,
                        f"{fq_table} expected {expected_count} rows, got {actual_count}",
                    )

                    col_meta = con.execute(f"DESCRIBE {fq_table}").fetchall()
                    col_names = [row[0] for row in col_meta]
                    for lineage_col in EXPECTED_LINEAGE_COLUMNS:
                        self.assertIn(
                            lineage_col,
                            col_names,
                            f"{fq_table} missing lineage column {lineage_col}",
                        )

                    non_lineage_cols = [
                        (name, dtype)
                        for name, dtype, *_ in col_meta
                        if not name.startswith("_")
                    ]
                    expected_hash = get_schema_hash(non_lineage_cols)

                    self.assertIn(fq_table, audit_by_table)
                    (
                        _tbl,
                        source_file,
                        audit_count,
                        audit_col_count,
                        audit_hash,
                        audit_cols_json,
                        audit_status,
                    ) = audit_by_table[fq_table]

                    self.assertEqual(source_file, f"{table}.csv")
                    self.assertEqual(audit_count, expected_count)
                    self.assertEqual(audit_col_count, len(non_lineage_cols))
                    self.assertEqual(audit_hash, expected_hash)
                    self.assertEqual(
                        audit_hash,
                        dwh_hashes.get(fq_table),
                        f"{fq_table} schema hash drifted from warehouse audit log",
                    )
                    self.assertEqual(json.loads(audit_cols_json), [list(c) for c in non_lineage_cols])
                    self.assertEqual(audit_status, "SUCCESS")

        logger.info("Verified isolated Bronze raw ingestion for batch %s.", batch_id)

    def test_dynamic_excel_sync_updates_csv_cautiously(self):
        raw_schema = os.getenv("DBT_RAW_SCHEMA")
        self.assertTrue(raw_schema)

        def write_valid_workbook(xlsx_path, extra_row=False):
            wb = openpyxl.Workbook()
            ws_customers = wb.active
            ws_customers.title = "Customers"
            ws_customers.append(
                ["customer_id", "customer_name", "registration_date", "birth_date"]
            )
            ws_customers.append(
                ["C00001", "Wulan Purnawati", datetime(2025, 2, 20, 0, 0), date(1977, 1, 28)]
            )
            ws_customers.append(
                ["C00002", "Rangga Budiman", datetime(2024, 1, 22, 0, 0), date(1993, 5, 11)]
            )
            if extra_row:
                ws_customers.append(
                    ["C00003", "Ifa Santoso", datetime(2025, 6, 11, 0, 0), date(1990, 4, 30)]
                )

            ws_tx = wb.create_sheet(title="Transactions")
            ws_tx.append(
                ["transaction_id", "customer_id", "branch_id", "transaction_date", "amount"]
            )
            ws_tx.append(
                ["TX000001", "C00001", "B001", datetime(2025, 7, 11, 3, 11, 0), None]
            )
            ws_tx.append(
                ["TX000002", "C00002", "B001", datetime(2026, 5, 1, 9, 25, 0), 3841032]
            )
            if extra_row:
                ws_tx.append(
                    ["TX000003", "C00003", "B002", datetime(2026, 5, 2, 10, 15, 0), 4198453]
                )

            ws_branches = wb.create_sheet(title="Branches")
            ws_branches.append(["branch_id", "branch_name", "opening_date"])
            ws_branches.append(["B001", "Makassar Branch 1", datetime(2021, 6, 24, 0, 0)])
            if extra_row:
                ws_branches.append(["B002", "Bandung Branch 2", datetime(2022, 6, 1, 0, 0)])

            wb.save(xlsx_path)
            wb.close()

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_root = Path(tmp_dir)
            tmp_data_dir = tmp_root / "data_sources"
            tmp_data_dir.mkdir(parents=True, exist_ok=True)
            tmp_db = tmp_root / "test_dynamic_excel.dwh"
            tmp_alerts_dir = tmp_root / "alerts"

            unrelated_xlsx = tmp_root / "unrelated_notes.xlsx"
            unrelated_wb = openpyxl.Workbook()
            unrelated_ws = unrelated_wb.active
            unrelated_ws.title = "notes"
            unrelated_ws.append(["note_id", "body"])
            unrelated_ws.append([1, "ignore me"])
            unrelated_wb.save(unrelated_xlsx)
            unrelated_wb.close()

            lock_file = tmp_data_dir / "~$fake.xlsx"
            lock_file.write_bytes(b"excel-lock-file-not-a-zip")

            v1_xlsx = tmp_root / "source_v1.xlsx"
            write_valid_workbook(v1_xlsx, extra_row=False)

            batch_1 = ingest_raw(
                db_path=str(tmp_db),
                data_dir=str(tmp_data_dir),
                raw_schema=raw_schema,
                alerts_dir=str(tmp_alerts_dir),
            )
            self.assertTrue(batch_1.startswith("batch_"))
            self.assertFalse(tmp_alerts_dir.exists())
            self.assertEqual(list(tmp_data_dir.glob("*.tmp")), [])

            with open(tmp_data_dir / "customers.csv", encoding="utf-8", newline="") as fh:
                cust_rows = list(csv.reader(fh))
            self.assertEqual(len(cust_rows), 3)
            self.assertEqual(cust_rows[1][2], "2025-02-20")
            self.assertEqual(cust_rows[1][3], "1977-01-28")

            with open(tmp_data_dir / "transactions.csv", encoding="utf-8", newline="") as fh:
                tx_rows = list(csv.reader(fh))
            self.assertEqual(len(tx_rows), 3)
            self.assertEqual(tx_rows[1][3], "2025-07-11 03:11:00")
            self.assertEqual(tx_rows[1][4], "")
            self.assertEqual(tx_rows[2][4], "3841032")
            self.assertNotIn(".", tx_rows[2][4])

            with duckdb.connect(str(tmp_db), read_only=True) as con:
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.customers").fetchone()[0],
                    2,
                )
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.transactions").fetchone()[0],
                    2,
                )
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.branches").fetchone()[0],
                    1,
                )

            csv_paths = [
                tmp_data_dir / f"{tbl}.csv" for tbl in ("customers", "transactions", "branches")
            ]
            max_csv_mtime_run1 = max(p.stat().st_mtime for p in csv_paths)

            v2_xlsx = tmp_data_dir / "source_v2.xlsx"
            write_valid_workbook(v2_xlsx, extra_row=True)
            bumped_mtime = max_csv_mtime_run1 + 10.0
            os.utime(v2_xlsx, (bumped_mtime, bumped_mtime))

            batch_2 = ingest_raw(
                db_path=str(tmp_db),
                data_dir=str(tmp_data_dir),
                raw_schema=raw_schema,
                alerts_dir=str(tmp_alerts_dir),
            )
            self.assertNotEqual(batch_2, batch_1)
            self.assertEqual(list(tmp_data_dir.glob("*.tmp")), [])

            with open(tmp_data_dir / "customers.csv", encoding="utf-8", newline="") as fh:
                cust_rows_v2 = list(csv.reader(fh))
            self.assertEqual(len(cust_rows_v2), 4)
            self.assertEqual(cust_rows_v2[3][0], "C00003")

            with open(tmp_data_dir / "transactions.csv", encoding="utf-8", newline="") as fh:
                tx_rows_v2 = list(csv.reader(fh))
            self.assertEqual(len(tx_rows_v2), 4)
            self.assertEqual(tx_rows_v2[3][4], "4198453")

            with duckdb.connect(str(tmp_db), read_only=True) as con:
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.customers").fetchone()[0],
                    3,
                )
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.transactions").fetchone()[0],
                    3,
                )
                self.assertEqual(
                    con.execute(f"SELECT COUNT(*) FROM {raw_schema}.branches").fetchone()[0],
                    2,
                )

            mtimes_before_run3 = {p.name: p.stat().st_mtime for p in csv_paths}

            batch_3 = ingest_raw(
                db_path=str(tmp_db),
                data_dir=str(tmp_data_dir),
                raw_schema=raw_schema,
                alerts_dir=str(tmp_alerts_dir),
            )
            self.assertNotEqual(batch_3, batch_2)
            self.assertFalse(tmp_alerts_dir.exists())

            mtimes_after_run3 = {p.name: p.stat().st_mtime for p in csv_paths}
            self.assertEqual(
                mtimes_after_run3,
                mtimes_before_run3,
                "CSVs must not be rewritten when Excel source mtime has not changed",
            )

        logger.info("Verified dynamic Excel discovery, atomic CSV sync, and cautious skip.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
