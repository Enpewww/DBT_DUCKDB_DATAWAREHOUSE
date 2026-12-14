"""Unit tests for CSV alerting, operational monitoring, date-versioned HTML DQ reporting, and Docker/Airflow contracts."""

import ast
import csv
import json
import logging
import os
import re
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import duckdb
import yaml

from scripts import run_pipeline as run_pipeline_module
from scripts.alerting import ALERT_CSV_COLUMNS, emit_alert, load_alerts_history
from scripts.env_loader import load_env
from scripts.generate_validation_report import (
    _classify_daily_alerts,
    _render_html,
    generate_validation_report,
)
from scripts.logger import setup_logging
from scripts.monitoring import (
    check_schema_drift,
    check_source_freshness,
    evaluate_mismatches_and_freshness,
)

load_env()
setup_logging()

logger = logging.getLogger(__name__)

EXPECTED_ALERT_CSV_COLUMNS = [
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

EXPECTED_DAG_TASK_IDS = [
    "check_source_freshness",
    "ingest_bronze_raw",
    "check_schema_drift",
    "dbt_run_medallion",
    "dbt_snapshot_mismatches",
    "dbt_test_validation",
    "evaluate_alerts_and_mismatches",
    "generate_validation_html",
    "run_unit_tests",
]

EXPECTED_PINNED_PACKAGES = [
    "duckdb==2.0.1",
    "dbt-core==1.12.8",
    "dbt-duckdb==1.11.1",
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


def get_keyword_arg(call_node, keyword_name):
    for kw in call_node.keywords:
        if kw.arg == keyword_name:
            return kw.value
    return None


class TestMonitoringAndReporting(unittest.TestCase):
    """Verify CSV alerting, monitoring checks, date-versioned HTML DQ reporting, and Docker/Airflow static contracts."""

    def test_emit_alert_writes_daily_csv_and_appends_history(self):
        self.assertEqual(ALERT_CSV_COLUMNS, EXPECTED_ALERT_CSV_COLUMNS)
        today = datetime.now().strftime("%Y-%m-%d")

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            expected_csv_path = tmp_path / f"alerts_{today}.csv"

            first_path = emit_alert(
                alert_type="JOB_FAILURE",
                severity="CRITICAL",
                summary="Simulated Bronze ingestion failure for unit test",
                task_id="ingest_bronze_raw",
                dag_id="aid_duckdb_elt_pipeline",
                incident_ref="Incident 1",
                metrics={"rows_failed": 3, "table": "raw.transactions"},
                recommended_action="Inspect CSV source files and retry ingestion.",
                alerts_dir=tmp_dir,
            )
            second_path = emit_alert(
                alert_type="MISMATCHED_DATA_DETECTED",
                severity="WARNING",
                summary="Simulated mismatch alert for unit test",
                task_id="evaluate_alerts_and_mismatches",
                dag_id="aid_duckdb_elt_pipeline",
                incident_ref="Incidents 1 & 2",
                metrics={"quarantine_total": 10, "snapshot_active_total": 5},
                recommended_action="Inspect silver.quarantine_records and mismatch snapshots.",
                alerts_dir=tmp_dir,
            )

            self.assertIsInstance(first_path, Path)
            self.assertIsInstance(second_path, Path)
            self.assertEqual(first_path, expected_csv_path)
            self.assertEqual(second_path, expected_csv_path)
            self.assertTrue(expected_csv_path.is_file(), "Date-versioned alert CSV must exist")
            self.assertEqual(
                list(tmp_path.glob("*.json")),
                [],
                "emit_alert() must write zero .json files",
            )

            with expected_csv_path.open(mode="r", encoding="utf-8", newline="") as csv_file:
                reader = csv.DictReader(csv_file)
                self.assertEqual(reader.fieldnames, EXPECTED_ALERT_CSV_COLUMNS)
                csv_rows = list(reader)

            self.assertEqual(len(csv_rows), 2, "Multiple emit_alert() calls must append rows to the daily CSV")

            for row in csv_rows:
                for col in EXPECTED_ALERT_CSV_COLUMNS:
                    self.assertIn(col, row, f"CSV row missing column '{col}'")
                self.assertTrue(row["alert_id"].startswith("alert_"))
                self.assertTrue(row["timestamp_utc"].endswith("Z"))
                self.assertEqual(row["alert_date"], today)
                self.assertEqual(row["webhook_target"], os.getenv("ALERT_WEBHOOK_URL"))
                self.assertEqual(row["environment"], os.getenv("PIPELINE_ENV"))

            self.assertNotEqual(csv_rows[0]["alert_id"], csv_rows[1]["alert_id"])
            self.assertEqual(csv_rows[0]["severity"], "CRITICAL")
            self.assertEqual(csv_rows[0]["alert_type"], "JOB_FAILURE")
            self.assertEqual(
                json.loads(csv_rows[0]["metrics_json"]),
                {"rows_failed": 3, "table": "raw.transactions"},
            )
            self.assertEqual(csv_rows[1]["severity"], "WARNING")
            self.assertEqual(csv_rows[1]["alert_type"], "MISMATCHED_DATA_DETECTED")
            self.assertEqual(
                json.loads(csv_rows[1]["metrics_json"]),
                {"quarantine_total": 10, "snapshot_active_total": 5},
            )

            loaded_history = load_alerts_history(alerts_dir=tmp_dir)
            self.assertEqual(len(loaded_history), 2)
            self.assertEqual(
                [item["alert_id"] for item in loaded_history],
                [csv_rows[0]["alert_id"], csv_rows[1]["alert_id"]],
            )
            self.assertEqual(
                loaded_history[0]["metrics"],
                {"rows_failed": 3, "table": "raw.transactions"},
            )
            self.assertEqual(
                loaded_history[1]["metrics"],
                {"quarantine_total": 10, "snapshot_active_total": 5},
            )
            self.assertEqual(loaded_history[0]["metrics_json"], csv_rows[0]["metrics_json"])

            filtered_today = load_alerts_history(alerts_dir=tmp_dir, alert_date=today)
            self.assertEqual(filtered_today, loaded_history)
            self.assertEqual(
                load_alerts_history(alerts_dir=tmp_dir, alert_date="1999-01-01"),
                [],
            )

            older_csv_path = tmp_path / "alerts_2020-01-01.csv"
            with older_csv_path.open(mode="w", encoding="utf-8", newline="") as older_file:
                writer = csv.DictWriter(older_file, fieldnames=EXPECTED_ALERT_CSV_COLUMNS)
                writer.writeheader()
                writer.writerow(
                    {
                        "alert_id": "alert_20200101T000000Z_deadbeef",
                        "timestamp_utc": "2020-01-01T00:00:00Z",
                        "alert_date": "2020-01-01",
                        "environment": os.getenv("PIPELINE_ENV"),
                        "severity": "INFO",
                        "alert_type": "SOURCE_DELAY",
                        "incident_ref": "Incident 4",
                        "dag_id": "aid_duckdb_elt_pipeline",
                        "task_id": "check_source_freshness",
                        "summary": "Historical CSV alert row",
                        "metrics_json": json.dumps({"age_hours": 12.5}, sort_keys=True),
                        "recommended_action": "Verify historical feed.",
                        "webhook_target": os.getenv("ALERT_WEBHOOK_URL"),
                    }
                )

            multi_day_history = load_alerts_history(alerts_dir=tmp_dir)
            self.assertEqual(len(multi_day_history), 3)
            self.assertEqual(multi_day_history[0]["alert_date"], "2020-01-01")
            self.assertEqual(multi_day_history[0]["metrics"], {"age_hours": 12.5})
            self.assertEqual(len(load_alerts_history(alerts_dir=tmp_dir, alert_date=today)), 2)

            with self.assertRaises(ValueError):
                emit_alert(
                    alert_type="JOB_FAILURE",
                    severity="INVALID_SEVERITY",
                    summary="Invalid severity must be rejected",
                    alerts_dir=tmp_dir,
                )

        logger.info("Verified emit_alert() daily CSV schema, append behavior, and multi-day history loader.")

    def test_monitoring_source_schema_and_mismatch_checks(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)

            source_result = check_source_freshness(alerts_dir=tmp_dir)
            self.assertIsInstance(source_result, dict)
            self.assertEqual(source_result["check"], "source_freshness")
            self.assertEqual(source_result["missing_files"], [])
            self.assertIn(source_result["status"], ("OK", "WARNING"))
            self.assertEqual(len(source_result["files"]), 3)
            self.assertTrue(
                all(entry["exists"] for entry in source_result["files"]),
                "All 3 source CSV files must exist in DATA_SOURCES_DIR",
            )

            schema_result = check_schema_drift(alerts_dir=tmp_dir)
            self.assertIsInstance(schema_result, dict)
            self.assertEqual(schema_result["check"], "schema_drift")
            self.assertEqual(schema_result["status"], "OK")
            self.assertEqual(schema_result["drifted_tables"], [])
            self.assertEqual(len(schema_result["tables"]), 3)
            for table_entry in schema_result["tables"]:
                self.assertEqual(table_entry["status"], "MATCHED")
                self.assertEqual(
                    table_entry["baseline_schema_hash"],
                    table_entry["live_schema_hash"],
                )

            mismatch_result = evaluate_mismatches_and_freshness(alerts_dir=tmp_dir)
            self.assertIsInstance(mismatch_result, dict)
            self.assertEqual(mismatch_result["check"], "mismatches_and_freshness")
            self.assertEqual(
                mismatch_result["reconciliation_variances"],
                [],
                f"Unexpected Medallion reconciliation variance: {mismatch_result['reconciliation_variances']}",
            )
            self.assertEqual(len(mismatch_result["reconciliation"]), 3)
            self.assertGreater(mismatch_result["quarantine_total"], 0)
            self.assertGreater(mismatch_result["snapshot_active_total"], 0)
            self.assertIsInstance(mismatch_result["freshness"], dict)
            self.assertGreater(mismatch_result["freshness"]["fct_transactions_row_count"], 0)
            self.assertGreaterEqual(len(mismatch_result["alerts_emitted"]), 1)

            history = load_alerts_history(alerts_dir=tmp_dir)
            mismatch_alerts = [
                alert
                for alert in history
                if alert.get("alert_type") == "MISMATCHED_DATA_DETECTED"
            ]
            self.assertGreaterEqual(
                len(mismatch_alerts),
                1,
                "Expected MISMATCHED_DATA_DETECTED alert for known dataset anomalies",
            )
            latest_mismatch_alert = mismatch_alerts[-1]
            self.assertEqual(latest_mismatch_alert["severity"], "WARNING")
            self.assertEqual(
                latest_mismatch_alert["metrics"]["quarantine_total"],
                mismatch_result["quarantine_total"],
            )
            self.assertEqual(
                latest_mismatch_alert["metrics"]["snapshot_active_total"],
                mismatch_result["snapshot_active_total"],
            )

            today = datetime.now().strftime("%Y-%m-%d")
            expected_csv = tmp_path / f"alerts_{today}.csv"
            self.assertTrue(
                expected_csv.is_file(),
                f"Expected monitoring checks to write {expected_csv.name} into alerts_dir",
            )
            self.assertEqual(
                list(tmp_path.glob("*.json")),
                [],
                "Monitoring checks must not emit any JSON alert files",
            )

        logger.info("Verified source freshness, schema drift, and mismatch monitoring checks.")

    def test_generate_validation_report_produces_html(self):
        today = datetime.now().strftime("%Y-%m-%d")
        expected_report_name = f"dq_observability_report_{today}.html"
        expected_alerts_csv_name = f"alerts_{today}.csv"

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_html_dir = Path(tmp_dir) / "validation_html"
            tmp_alerts_dir = Path(tmp_dir) / "alerts"

            emit_alert(
                alert_type="MISMATCHED_DATA_DETECTED",
                severity="WARNING",
                summary="Synthetic alert for HTML validation report verification",
                task_id="test_generate_validation_report_produces_html",
                incident_ref="Incidents 1 & 2",
                metrics={"quarantine_total": 1},
                recommended_action="Verify quarantine records in report.",
                alerts_dir=tmp_alerts_dir,
            )

            report_path = generate_validation_report(
                output_dir=tmp_html_dir,
                alerts_dir=tmp_alerts_dir,
            )
            self.assertIsInstance(report_path, Path)
            self.assertTrue(report_path.is_file(), "Generated HTML report must exist")
            self.assertEqual(report_path.parent, tmp_html_dir)
            self.assertEqual(report_path.name, expected_report_name)

            html_files = list(tmp_html_dir.glob("dq_observability_report*.html"))
            self.assertEqual(
                len(html_files),
                1,
                "Report generator must write a single clean date-versioned HTML report per day",
            )
            self.assertEqual(list(tmp_alerts_dir.glob("*.json")), [])
            self.assertTrue((tmp_alerts_dir / expected_alerts_csv_name).is_file())

            html_content = report_path.read_text(encoding="utf-8")
            self.assertGreater(len(html_content), 1000)
            self.assertIn("<!DOCTYPE html>", html_content)
            self.assertNotIn("<script src=", html_content)
            self.assertNotIn('rel="stylesheet" href="http', html_content)
            self.assertNotIn("alerts_history.json", html_content)
            self.assertNotIn("Operational JSON Alerts History", html_content)

            expected_sections = [
                "Medallion Reconciliation",
                "RECONCILED",
                "dbt Execution &amp; Test Results",
                "Quarantine Breakdown",
                "silver.quarantine_records",
                "SCD Type 2 Mismatch Snapshots",
                "snap_mismatched_transactions",
                "IDR &amp; USD Strictly Separated",
                "IDR",
                "USD",
                "Bronze Schema Governance",
                "Operational CSV Alerts History",
                expected_alerts_csv_name,
                "MISMATCHED_DATA_DETECTED",
                "Synthetic alert for HTML validation report verification",
            ]
            for marker in expected_sections:
                self.assertIn(
                    marker,
                    html_content,
                    f"Generated HTML validation report missing expected section/content: {marker}",
                )

        logger.info("Verified self-contained date-versioned HTML validation report generation and CSV alerts rendering.")

    def test_docker_compose_dockerfile_and_dag_static_contract(self):
        compose_path = Path("docker-compose.yml")
        dockerfile_path = Path("Dockerfile")
        requirements_path = Path("requirements.txt")
        dag_path = Path("dags") / "aid_elt_pipeline_dag.py"
        env_path = Path(".env")

        for required_file in (compose_path, dockerfile_path, requirements_path, dag_path, env_path):
            self.assertTrue(required_file.is_file(), f"Required file missing: {required_file}")

        compose_text = compose_path.read_text(encoding="utf-8")
        compose_data = yaml.safe_load(compose_text)
        self.assertIsInstance(compose_data, dict)

        services = compose_data.get("services", {})
        for service_name in ("postgres", "airflow-init", "airflow-webserver", "airflow-scheduler"):
            self.assertIn(service_name, services, f"docker-compose.yml missing service '{service_name}'")
        self.assertNotIn("redis", services, "LocalExecutor stack must not include redis service")
        self.assertNotIn("airflow-worker", services, "LocalExecutor stack must not include airflow-worker service")

        postgres_service = services["postgres"]
        self.assertTrue(
            str(postgres_service.get("image", "")).startswith("postgres:"),
            "postgres metadata service must use a postgres image",
        )
        pg_env = postgres_service.get("environment", {})
        for pg_key in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"):
            self.assertIn(pg_key, pg_env, f"postgres service missing environment key '{pg_key}'")

        for airflow_service_name in ("airflow-webserver", "airflow-scheduler"):
            svc = services[airflow_service_name]
            svc_env = svc.get("environment", {})
            self.assertEqual(
                svc_env.get("AIRFLOW__CORE__EXECUTOR"),
                "LocalExecutor",
                f"{airflow_service_name} must use LocalExecutor",
            )
            svc_volumes = svc.get("volumes", [])
            self.assertIn(
                ".:/opt/airflow/project",
                svc_volumes,
                f"{airflow_service_name} must mount project root at /opt/airflow/project",
            )

        webserver_ports = [str(p) for p in services["airflow-webserver"].get("ports", [])]
        self.assertTrue(
            any(port_map.endswith(":8080") for port_map in webserver_ports),
            f"airflow-webserver must expose container port 8080 (found {webserver_ports})",
        )

        env_keys = set(parse_env_keys(env_path))
        interpolated_vars = sorted(set(re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", compose_text)))
        self.assertGreater(len(interpolated_vars), 0)
        missing_compose_vars = [var for var in interpolated_vars if var not in env_keys]
        self.assertEqual(
            missing_compose_vars,
            [],
            f"docker-compose.yml references undefined .env variables: {missing_compose_vars}",
        )

        dockerfile_text = dockerfile_path.read_text(encoding="utf-8")
        self.assertIn("FROM apache/airflow:", dockerfile_text)
        self.assertIn("COPY requirements.txt", dockerfile_text)
        self.assertIn("requirements.txt", dockerfile_text)
        self.assertRegex(dockerfile_text, r'pip"?\s+install')

        requirements_text = requirements_path.read_text(encoding="utf-8")
        for pinned_pkg in EXPECTED_PINNED_PACKAGES:
            self.assertIn(
                pinned_pkg,
                requirements_text,
                f"requirements.txt must pin '{pinned_pkg}'",
            )

        dag_source = dag_path.read_text(encoding="utf-8")
        dag_tree = ast.parse(dag_source, filename=str(dag_path))

        defined_functions = {
            node.name
            for node in ast.walk(dag_tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

        imports_emit_alert = False
        dag_calls = []
        bash_tasks_with_lines = []
        on_failure_callback_name = None

        for node in ast.walk(dag_tree):
            if isinstance(node, ast.ImportFrom) and node.module == "scripts.alerting":
                for alias in node.names:
                    if alias.name == "emit_alert":
                        imports_emit_alert = True
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if (
                        isinstance(target, ast.Name)
                        and target.id == "default_args"
                        and isinstance(node.value, ast.Dict)
                    ):
                        for key_node, val_node in zip(node.value.keys, node.value.values):
                            if (
                                isinstance(key_node, ast.Constant)
                                and key_node.value == "on_failure_callback"
                                and isinstance(val_node, ast.Name)
                            ):
                                on_failure_callback_name = val_node.id
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                if node.func.id == "DAG":
                    dag_calls.append(node)
                    cb_node = get_keyword_arg(node, "on_failure_callback")
                    if isinstance(cb_node, ast.Name):
                        on_failure_callback_name = cb_node.id
                elif node.func.id == "BashOperator":
                    task_id_node = get_keyword_arg(node, "task_id")
                    if isinstance(task_id_node, ast.Constant) and isinstance(task_id_node.value, str):
                        bash_tasks_with_lines.append((node.lineno, task_id_node.value))

        bash_task_ids = [task_id for _, task_id in sorted(bash_tasks_with_lines)]

        self.assertTrue(
            imports_emit_alert,
            "dags/aid_elt_pipeline_dag.py must import emit_alert from scripts.alerting",
        )
        self.assertEqual(len(dag_calls), 1, "Expected exactly 1 DAG(...) definition")

        dag_call = dag_calls[0]
        dag_id_node = get_keyword_arg(dag_call, "dag_id")
        self.assertIsInstance(dag_id_node, ast.Constant)
        self.assertEqual(dag_id_node.value, "aid_duckdb_elt_pipeline")

        max_active_runs_node = get_keyword_arg(dag_call, "max_active_runs")
        self.assertIsInstance(max_active_runs_node, ast.Constant)
        self.assertEqual(max_active_runs_node.value, 1)

        self.assertIsNotNone(
            on_failure_callback_name,
            "DAG must configure on_failure_callback in default_args or DAG(...)",
        )
        self.assertIn(
            on_failure_callback_name,
            defined_functions,
            f"on_failure_callback '{on_failure_callback_name}' must be defined in the DAG module",
        )
        self.assertEqual(
            bash_task_ids,
            EXPECTED_DAG_TASK_IDS,
            f"DAG BashOperator task_ids mismatch: expected {EXPECTED_DAG_TASK_IDS}, got {bash_task_ids}",
        )

        logger.info(
            "Verified Docker Compose, Dockerfile, requirements.txt, and Airflow DAG static contract (%d tasks).",
            len(bash_task_ids),
        )

    def test_emit_alert_and_run_pipeline_run_id_propagation_without_env_leak(self):
        self.assertEqual(ALERT_CSV_COLUMNS, EXPECTED_ALERT_CSV_COLUMNS)
        today = datetime.now().strftime("%Y-%m-%d")

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            csv_path = tmp_path / f"alerts_{today}.csv"

            caller_metrics = {"stage": "ingest"}
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("PIPELINE_RUN_ID", None)
                os.environ.pop("AIRFLOW_CTX_DAG_RUN_ID", None)

                emit_alert(
                    alert_type="PIPELINE_FAILURE",
                    severity="CRITICAL",
                    summary="Explicit run_id alert",
                    task_id="run_pipeline",
                    metrics=caller_metrics,
                    alerts_dir=tmp_dir,
                    run_id="run_explicit_001",
                )
                self.assertEqual(
                    caller_metrics,
                    {"stage": "ingest"},
                    "emit_alert() must not mutate the caller's metrics dict",
                )

                os.environ["PIPELINE_RUN_ID"] = "run_env_002"
                emit_alert(
                    alert_type="MISMATCHED_DATA_DETECTED",
                    severity="WARNING",
                    summary="Env PIPELINE_RUN_ID alert",
                    task_id="evaluate_alerts_and_mismatches",
                    metrics={"quarantine_total": 4},
                    alerts_dir=tmp_dir,
                )
                emit_alert(
                    alert_type="JOB_FAILURE",
                    severity="CRITICAL",
                    summary="Preserve existing metrics run_id",
                    task_id="ingest_bronze_raw",
                    metrics={"run_id": "run_preexisting_metric"},
                    alerts_dir=tmp_dir,
                )

                os.environ.pop("PIPELINE_RUN_ID", None)
                os.environ["AIRFLOW_CTX_DAG_RUN_ID"] = "airflow_dag_run_003"
                emit_alert(
                    alert_type="SOURCE_DELAY",
                    severity="WARNING",
                    summary="Airflow DAG run_id fallback",
                    task_id="check_source_freshness",
                    alerts_dir=tmp_dir,
                )

            with csv_path.open(mode="r", encoding="utf-8", newline="") as csv_file:
                reader = csv.DictReader(csv_file)
                self.assertEqual(reader.fieldnames, EXPECTED_ALERT_CSV_COLUMNS)
                rows = list(reader)

            self.assertEqual(len(rows), 4)
            history = load_alerts_history(alerts_dir=tmp_dir)
            self.assertEqual(
                [item["metrics"].get("run_id") for item in history],
                [
                    "run_explicit_001",
                    "run_env_002",
                    "run_preexisting_metric",
                    "airflow_dag_run_003",
                ],
            )

            # Verify run_pipeline() propagates run_id cleanly and restores PIPELINE_RUN_ID on success.
            observed_env_in_child = {}

            def fake_monitoring(**kwargs):
                observed_env_in_child["PIPELINE_RUN_ID"] = os.environ.get("PIPELINE_RUN_ID")
                return {}

            fake_report_path = tmp_path / "dq_observability_report_mock.html"
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("PIPELINE_RUN_ID", None)
                os.environ.pop("AIRFLOW_CTX_DAG_RUN_ID", None)
                with (
                    mock.patch.object(run_pipeline_module, "find_dbt_executable", return_value=Path("dbt")),
                    mock.patch.object(run_pipeline_module, "verify_raw_layer", return_value=True),
                    mock.patch.object(run_pipeline_module, "run_dbt_command", return_value=None),
                    mock.patch.object(run_pipeline_module, "check_schema_drift", side_effect=fake_monitoring),
                    mock.patch.object(run_pipeline_module, "evaluate_mismatches_and_freshness", return_value={}),
                    mock.patch.object(
                        run_pipeline_module,
                        "generate_validation_report",
                        return_value=fake_report_path,
                    ) as mock_gen_report,
                ):
                    run_pipeline_module.run_pipeline(
                        alerts_dir=tmp_dir,
                        output_dir=tmp_dir,
                    )

                self.assertNotIn(
                    "PIPELINE_RUN_ID",
                    os.environ,
                    "run_pipeline() must not leak PIPELINE_RUN_ID after exit",
                )
                generated_run_id = observed_env_in_child.get("PIPELINE_RUN_ID")
                self.assertIsNotNone(generated_run_id)
                self.assertTrue(generated_run_id.startswith("run_"))
                mock_gen_report.assert_called_once()
                self.assertEqual(mock_gen_report.call_args.kwargs.get("run_id"), generated_run_id)

            # Verify run_pipeline() records run_id in PIPELINE_FAILURE alert and restores prior env on failure.
            fail_alerts_dir = tmp_path / "fail_alerts"
            with mock.patch.dict(os.environ, {"PIPELINE_RUN_ID": "outer_prior_run"}, clear=False):
                with (
                    mock.patch.object(run_pipeline_module, "find_dbt_executable", return_value=Path("dbt")),
                    mock.patch.object(run_pipeline_module, "verify_raw_layer", return_value=True),
                    mock.patch.object(
                        run_pipeline_module,
                        "run_dbt_command",
                        side_effect=RuntimeError("Simulated DuckDB lock"),
                    ),
                ):
                    with self.assertRaises(RuntimeError):
                        run_pipeline_module.run_pipeline(
                            alerts_dir=fail_alerts_dir,
                            output_dir=tmp_dir,
                            run_id="run_failed_009",
                        )

                self.assertEqual(
                    os.environ.get("PIPELINE_RUN_ID"),
                    "outer_prior_run",
                    "run_pipeline() must restore pre-existing PIPELINE_RUN_ID even after raising",
                )

            fail_history = load_alerts_history(alerts_dir=fail_alerts_dir)
            self.assertEqual(len(fail_history), 1)
            self.assertEqual(fail_history[0]["alert_type"], "PIPELINE_FAILURE")
            self.assertEqual(fail_history[0]["severity"], "CRITICAL")
            self.assertEqual(fail_history[0]["metrics"].get("run_id"), "run_failed_009")

        logger.info("Verified run_id propagation across alerting and run_pipeline without env leaks.")

    def test_alert_recovery_classification_edge_cases(self):
        healthy_dbt = {
            "available": True,
            "generated_at": "2026-12-14T07:57:36.747725Z",
            "failed": 0,
            "warned": 0,
            "passed": 158,
            "total": 158,
            "rows": [],
        }

        # (a1) Earlier PIPELINE_FAILURE and JOB_FAILURE with different run_id -> RECOVERED
        alerts_diff_run = [
            {
                "alert_id": "a1",
                "timestamp_utc": "2026-12-14T07:49:25.368412Z",
                "severity": "CRITICAL",
                "alert_type": "PIPELINE_FAILURE",
                "metrics": {"run_id": "run_old_1"},
            },
            {
                "alert_id": "a2",
                "timestamp_utc": "2026-12-14T07:50:00.000000Z",
                "severity": "CRITICAL",
                "alert_type": "JOB_FAILURE",
                "metrics": {"run_id": "run_old_2"},
            },
        ]
        res_a1 = _classify_daily_alerts(
            alerts_diff_run,
            healthy_dbt,
            all_reconciled=True,
            current_run_id="run_current_3",
        )
        self.assertEqual(res_a1["total"], 2)
        self.assertEqual(res_a1["active_critical"], 0)
        self.assertEqual(res_a1["recovered_critical"], 2)
        self.assertEqual([a["alert_status"] for a in res_a1["alerts"]], ["RECOVERED", "RECOVERED"])

        # (a2) Legacy earlier PIPELINE_FAILURE without run_id + active WARNING alerts
        alerts_legacy = [
            {
                "alert_id": "a_legacy",
                "timestamp_utc": "2026-12-14T07:49:25.368412Z",
                "severity": "CRITICAL",
                "alert_type": "PIPELINE_FAILURE",
                "metrics": {},
            },
            {
                "alert_id": "a_warn_1",
                "timestamp_utc": "2026-12-14T07:57:38.470747Z",
                "severity": "WARNING",
                "alert_type": "MISMATCHED_DATA_DETECTED",
                "metrics": {},
            },
            {
                "alert_id": "a_warn_2",
                "timestamp_utc": "2026-12-14T07:57:38.473674Z",
                "severity": "WARNING",
                "alert_type": "DATA_FRESHNESS_BREACH",
                "metrics": {},
            },
        ]
        for current_run_id in (None, "run_new_4"):
            res_legacy = _classify_daily_alerts(
                alerts_legacy,
                healthy_dbt,
                all_reconciled=True,
                current_run_id=current_run_id,
            )
            self.assertEqual(res_legacy["total"], 3)
            self.assertEqual(res_legacy["active_critical"], 0)
            self.assertEqual(res_legacy["recovered_critical"], 1)
            self.assertEqual(res_legacy["active_warning"], 2)
            self.assertEqual(
                [a["alert_status"] for a in res_legacy["alerts"]],
                ["RECOVERED", "ACTIVE", "ACTIVE"],
            )

        # (b) PIPELINE_FAILURE / JOB_FAILURE occurring AFTER latest successful dbt run -> stays ACTIVE
        alerts_after_dbt = [
            {
                "alert_id": "a_after_diff",
                "timestamp_utc": "2026-12-14T07:59:00.000000Z",
                "severity": "CRITICAL",
                "alert_type": "PIPELINE_FAILURE",
                "metrics": {"run_id": "run_other"},
            },
            {
                "alert_id": "a_after_legacy",
                "timestamp_utc": "2026-12-14T07:59:05.000000Z",
                "severity": "CRITICAL",
                "alert_type": "JOB_FAILURE",
                "metrics": {},
            },
            {
                "alert_id": "a_same_run",
                "timestamp_utc": "2026-12-14T07:57:00.000000Z",
                "severity": "CRITICAL",
                "alert_type": "PIPELINE_FAILURE",
                "metrics": {"run_id": "run_current_3"},
            },
        ]
        res_b = _classify_daily_alerts(
            alerts_after_dbt,
            healthy_dbt,
            all_reconciled=True,
            current_run_id="run_current_3",
        )
        self.assertEqual(res_b["active_critical"], 3)
        self.assertEqual(res_b["recovered_total"], 0)
        self.assertEqual([a["alert_status"] for a in res_b["alerts"]], ["ACTIVE", "ACTIVE", "ACTIVE"])

        # (c) Non-job CRITICAL alerts even before dbt run -> stay ACTIVE
        alerts_non_job_crit = [
            {
                "alert_id": "a_drift",
                "timestamp_utc": "2026-12-14T07:40:00.000000Z",
                "severity": "CRITICAL",
                "alert_type": "SCHEMA_DRIFT",
                "metrics": {"run_id": "run_old_1"},
            },
            {
                "alert_id": "a_fresh_crit",
                "timestamp_utc": "2026-12-14T07:45:00.000000Z",
                "severity": "CRITICAL",
                "alert_type": "DATA_FRESHNESS_BREACH",
                "metrics": {},
            },
        ]
        res_c = _classify_daily_alerts(
            alerts_non_job_crit,
            healthy_dbt,
            all_reconciled=True,
            current_run_id="run_current_3",
        )
        self.assertEqual(res_c["active_critical"], 2)
        self.assertEqual(res_c["recovered_total"], 0)
        self.assertEqual([a["alert_status"] for a in res_c["alerts"]], ["ACTIVE", "ACTIVE"])

        # (d) Earlier PIPELINE_FAILURE when dbt failed or reconciliation is MISMATCH -> stays ACTIVE
        dbt_failed = dict(healthy_dbt, failed=1)
        res_d_dbt = _classify_daily_alerts(
            alerts_diff_run[:1],
            dbt_failed,
            all_reconciled=True,
            current_run_id="run_current_3",
        )
        self.assertEqual(res_d_dbt["active_critical"], 1)
        self.assertEqual(res_d_dbt["recovered_total"], 0)
        self.assertEqual(res_d_dbt["alerts"][0]["alert_status"], "ACTIVE")

        res_d_mismatch = _classify_daily_alerts(
            alerts_diff_run[:1],
            healthy_dbt,
            all_reconciled=False,
            current_run_id="run_current_3",
        )
        self.assertEqual(res_d_mismatch["active_critical"], 1)
        self.assertEqual(res_d_mismatch["recovered_total"], 0)
        self.assertEqual(res_d_mismatch["alerts"][0]["alert_status"], "ACTIVE")

        logger.info("Verified _classify_daily_alerts() across all recovery and active edge cases.")

    def test_render_html_recovered_vs_active_overall_health_and_isolated_report(self):
        base_dwh_reconciled = {
            "available": True,
            "error": None,
            "reconciliation": [
                {
                    "entity_name": "transactions",
                    "bronze_row_count": 100,
                    "silver_clean_row_count": 90,
                    "quarantine_row_count": 10,
                    "mismatch_snapshot_row_count": 10,
                    "gold_row_count": 90,
                    "gold_unknown_member_count": 0,
                    "bronze_to_silver_variance": 0,
                    "silver_to_gold_variance": 0,
                    "reconciliation_status": "RECONCILED",
                    "audited_at": "2026-12-14 07:57:30",
                }
            ],
            "quarantine": [],
            "quarantine_total": 10,
            "snapshots": [],
            "snapshot_active_total": 10,
            "ingestion_audit": [],
            "freshness": {"total_tx": 90, "broken_fk_tx": 0, "fraud_tx": 1, "late_updated_tx": 0},
            "currency_totals": [
                {"currency": "IDR", "tx_count": 60, "total_amount": 1000000.0, "avg_amount": 16666.67, "fraud_count": 1},
                {"currency": "USD", "tx_count": 30, "total_amount": 5000.0, "avg_amount": 166.67, "fraud_count": 0},
            ],
        }
        healthy_dbt = {
            "available": True,
            "dbt_version": "1.12.8",
            "generated_at": "2026-12-14T07:57:36.747725Z",
            "command": "test",
            "elapsed_time": 1.23,
            "total": 158,
            "passed": 158,
            "failed": 0,
            "warned": 0,
            "skipped": 0,
            "rows": [],
        }

        def extract_header_html(rendered_html):
            match = re.search(r"<header>.*?</header>", rendered_html, flags=re.DOTALL)
            self.assertIsNotNone(match, "Rendered HTML must include <header>...</header>")
            return match.group(0)

        earlier_failure = {
            "alert_id": "alert_earlier",
            "timestamp_utc": "2026-12-14T07:49:25.368412Z",
            "severity": "CRITICAL",
            "alert_type": "PIPELINE_FAILURE",
            "incident_ref": "Incident 1",
            "task_id": "run_pipeline",
            "summary": "Earlier DuckDB lock failure",
            "recommended_action": "Re-run pipeline.",
            "metrics": {},
        }
        active_warning = {
            "alert_id": "alert_warn",
            "timestamp_utc": "2026-12-14T07:57:38.470747Z",
            "severity": "WARNING",
            "alert_type": "MISMATCHED_DATA_DETECTED",
            "incident_ref": "Incidents 1 & 2",
            "task_id": "evaluate_alerts_and_mismatches",
            "summary": "Active mismatch warning",
            "recommended_action": "Inspect quarantine.",
            "metrics": {"run_id": "run_recovered_002"},
        }

        # Case 1: Earlier PIPELINE_FAILURE recovered + active WARNING -> header WARNING, Section 7 keeps both rows
        html_warning = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T07:57:40Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=healthy_dbt,
            dwh_data=base_dwh_reconciled,
            alerts=[earlier_failure, active_warning],
            current_run_id="run_recovered_002",
        )
        header_warn = extract_header_html(html_warning)
        self.assertIn('<span class="badge badge-warn">WARNING</span>', header_warn)
        self.assertNotIn('<span class="badge badge-crit">CRITICAL</span>', header_warn)
        self.assertIn("Run ID: run_recovered_002", header_warn)
        self.assertIn("Active CRITICAL: 0 (1 recovered) &middot; WARNING: 1", html_warning)
        self.assertIn("<th>Status</th>", html_warning)
        self.assertIn("Earlier DuckDB lock failure", html_warning)
        self.assertIn('<span class="badge badge-ok">RECOVERED</span>', html_warning)
        self.assertIn('<span class="badge badge-warn">ACTIVE</span>', html_warning)

        # Case 2: Earlier PIPELINE_FAILURE recovered + zero active warnings -> header HEALTHY
        html_healthy = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T07:57:40Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=healthy_dbt,
            dwh_data=base_dwh_reconciled,
            alerts=[earlier_failure],
            current_run_id="run_recovered_002",
        )
        header_healthy = extract_header_html(html_healthy)
        self.assertIn('<span class="badge badge-ok">HEALTHY</span>', header_healthy)
        self.assertIn("Earlier DuckDB lock failure", html_healthy)
        self.assertIn('<span class="badge badge-ok">RECOVERED</span>', html_healthy)

        # Case 3a: Post-dbt PIPELINE_FAILURE -> stays ACTIVE & header CRITICAL
        post_dbt_failure = dict(
            earlier_failure,
            alert_id="alert_post",
            timestamp_utc="2026-12-14T07:59:00Z",
            summary="Post-dbt failure",
            metrics={"run_id": "run_other"},
        )
        html_post_fail = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T08:00:00Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=healthy_dbt,
            dwh_data=base_dwh_reconciled,
            alerts=[post_dbt_failure],
            current_run_id="run_recovered_002",
        )
        self.assertIn('<span class="badge badge-crit">CRITICAL</span>', extract_header_html(html_post_fail))
        self.assertIn('<span class="badge badge-crit">ACTIVE</span>', html_post_fail)

        # Case 3b: Non-job CRITICAL alert (SCHEMA_DRIFT) before dbt -> stays ACTIVE & header CRITICAL
        schema_drift_crit = dict(
            earlier_failure,
            alert_id="alert_drift",
            alert_type="SCHEMA_DRIFT",
            summary="Schema drift detected",
            metrics={"run_id": "run_old_1"},
        )
        html_drift = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T07:57:40Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=healthy_dbt,
            dwh_data=base_dwh_reconciled,
            alerts=[schema_drift_crit],
            current_run_id="run_recovered_002",
        )
        self.assertIn('<span class="badge badge-crit">CRITICAL</span>', extract_header_html(html_drift))
        self.assertIn('<span class="badge badge-crit">ACTIVE</span>', html_drift)

        # Case 3c: Earlier PIPELINE_FAILURE with dbt failed or MISMATCH reconciliation -> header CRITICAL
        html_dbt_fail = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T07:57:40Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=dict(healthy_dbt, failed=1),
            dwh_data=base_dwh_reconciled,
            alerts=[earlier_failure],
            current_run_id="run_recovered_002",
        )
        self.assertIn('<span class="badge badge-crit">CRITICAL</span>', extract_header_html(html_dbt_fail))

        dwh_mismatch = dict(
            base_dwh_reconciled,
            reconciliation=[
                dict(
                    base_dwh_reconciled["reconciliation"][0],
                    bronze_to_silver_variance=2,
                    reconciliation_status="MISMATCH",
                )
            ],
        )
        html_mismatch = _render_html(
            report_date="2026-12-14",
            generated_at_utc="2026-12-14T07:57:40Z",
            environment="local",
            sla_hours="24",
            db_path=Path("isolated.dwh"),
            dbt_data=healthy_dbt,
            dwh_data=dwh_mismatch,
            alerts=[earlier_failure],
            current_run_id="run_recovered_002",
        )
        self.assertIn('<span class="badge badge-crit">CRITICAL</span>', extract_header_html(html_mismatch))

        # Isolated end-to-end generate_validation_report() using only temp DuckDB + temp dbt/alerts/html dirs
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            tmp_db = tmp_path / "isolated_test.dwh"
            tmp_dbt_dir = tmp_path / "dbt_project"
            tmp_target_dir = tmp_dbt_dir / "target"
            tmp_target_dir.mkdir(parents=True, exist_ok=True)
            tmp_alerts_dir = tmp_path / "alerts"
            tmp_html_dir = tmp_path / "validation_html"

            with duckdb.connect(str(tmp_db)) as con:
                con.execute("CREATE SCHEMA mart;")
                con.execute(
                    """
                    CREATE TABLE mart.mart_dq_reconciliation_audit (
                        entity_name VARCHAR,
                        bronze_row_count BIGINT,
                        silver_clean_row_count BIGINT,
                        quarantine_row_count BIGINT,
                        mismatch_snapshot_row_count BIGINT,
                        gold_row_count BIGINT,
                        gold_unknown_member_count BIGINT,
                        bronze_to_silver_variance BIGINT,
                        silver_to_gold_variance BIGINT,
                        reconciliation_status VARCHAR,
                        audited_at VARCHAR
                    );
                    """
                )
                con.execute(
                    """
                    INSERT INTO mart.mart_dq_reconciliation_audit VALUES
                    ('transactions', 10, 10, 0, 0, 10, 0, 0, 0, 'RECONCILED', '2026-12-14T07:57:30Z');
                    """
                )

            emit_alert(
                alert_type="PIPELINE_FAILURE",
                severity="CRITICAL",
                summary="Isolated earlier run failure",
                task_id="run_pipeline",
                incident_ref="Incident 1",
                alerts_dir=tmp_alerts_dir,
                run_id="run_iso_old",
            )

            # Write dbt run_results.json with a future UTC timestamp relative to the emitted alert
            run_results_payload = {
                "metadata": {
                    "dbt_version": "1.12.8",
                    "generated_at": "2099-01-01T00:00:00.000000Z",
                },
                "args": {"which": "test"},
                "elapsed_time": 0.5,
                "results": [
                    {
                        "unique_id": "test.aid_dwh.isolated_pass",
                        "status": "pass",
                        "execution_time": 0.1,
                        "failures": 0,
                        "message": "",
                    }
                ],
            }
            (tmp_target_dir / "run_results.json").write_text(
                json.dumps(run_results_payload),
                encoding="utf-8",
            )

            report_path = generate_validation_report(
                db_path=tmp_db,
                dbt_project_dir=tmp_dbt_dir,
                output_dir=tmp_html_dir,
                alerts_dir=tmp_alerts_dir,
                run_id="run_iso_current",
            )
            self.assertTrue(report_path.is_file())
            iso_html = report_path.read_text(encoding="utf-8")
            self.assertIn('<span class="badge badge-ok">HEALTHY</span>', extract_header_html(iso_html))
            self.assertIn("Run ID: run_iso_current", extract_header_html(iso_html))
            self.assertIn("Isolated earlier run failure", iso_html)
            self.assertIn('<span class="badge badge-ok">RECOVERED</span>', iso_html)

        logger.info("Verified _render_html() and isolated generate_validation_report() recovery rendering.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
