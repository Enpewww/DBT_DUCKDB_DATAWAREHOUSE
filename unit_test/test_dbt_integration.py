"""Integration tests for dbt run, snapshot, test, and incremental MERGE idempotency."""

import json
import logging
import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
import duckdb
from scripts.env_loader import load_env
from scripts.logger import setup_logging

load_env()
setup_logging()

logger = logging.getLogger(__name__)

EXPECTED_CLEAN_TX_COUNT = 11747


def get_dbt_executable():
    dbt_bin = Path(sys.executable).parent / "dbt"
    if dbt_bin.is_file():
        return str(dbt_bin)
    path_dbt = shutil.which("dbt")
    if path_dbt:
        return path_dbt
    logger.error("dbt executable not found next to Python (%s) or on PATH", dbt_bin)
    raise FileNotFoundError(
        f"dbt executable not found next to Python ({dbt_bin}) or on PATH"
    )


def run_dbt_command(subcommand):
    load_env()
    project_dir = Path(os.getenv("DBT_PROJECT_DIR"))
    profiles_dir = Path(os.getenv("DBT_PROFILES_DIR"))
    target = os.getenv("DBT_TARGET")

    cmd = [
        get_dbt_executable(),
        subcommand,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(profiles_dir),
        "--target",
        target,
    ]
    logger.info("Executing dbt %s (target=%s)", subcommand, target)
    result = subprocess.run(
        cmd,
        env=os.environ.copy(),
        capture_output=True,
        text=True,
        check=False,
    )
    run_results_path = project_dir / "target" / "run_results.json"
    run_results = {}
    if run_results_path.is_file():
        run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    return result, run_results


def get_currency_metrics(db_path, table_fqn):
    with duckdb.connect(str(db_path), read_only=True) as con:
        total_rows = con.execute(f"SELECT COUNT(*) FROM {table_fqn}").fetchone()[0]
        rows = con.execute(
            f"""
            SELECT currency, COUNT(*) AS tx_cnt, ROUND(SUM(amount), 2) AS total_amount
            FROM {table_fqn}
            GROUP BY currency
            ORDER BY currency
            """
        ).fetchall()
    return total_rows, {currency: (cnt, float(total)) for currency, cnt, total in rows}


class TestDbtIntegration(unittest.TestCase):
    """Verify full dbt run/snapshot/test execution and Incident 1 MERGE idempotency."""

    def assert_dbt_succeeded_cleanly(self, subcommand, result, run_results):
        self.assertEqual(
            result.returncode,
            0,
            f"dbt {subcommand} failed (exit {result.returncode}):\n"
            f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}",
        )
        node_results = run_results.get("results", [])
        self.assertGreater(
            len(node_results),
            0,
            f"dbt {subcommand} produced 0 node results in target/run_results.json",
        )
        bad_nodes = [
            (r.get("unique_id"), r.get("status"), r.get("message"))
            for r in node_results
            if r.get("status") not in ("success", "pass")
        ]
        self.assertEqual(
            bad_nodes,
            [],
            f"dbt {subcommand} had failures/errors/warnings: {bad_nodes}",
        )
        logger.info("dbt %s passed cleanly (%d nodes).", subcommand, len(node_results))

    def test_01_dbt_run_snapshot_and_test_pass_with_zero_errors(self):
        for subcommand in ("run", "snapshot", "test"):
            result, run_results = run_dbt_command(subcommand)
            self.assert_dbt_succeeded_cleanly(subcommand, result, run_results)

    def test_02_incremental_merge_retry_has_zero_duplicate_inflation(self):
        db_path = Path(os.getenv("DUCKDB_PATH"))
        silver_schema = os.getenv("DBT_SILVER_SCHEMA")
        gold_schema = os.getenv("DBT_GOLD_SCHEMA")

        stg_table = f"{silver_schema}.stg_transactions"
        fct_table = f"{gold_schema}.fct_transactions"

        stg_before_count, stg_before_sums = get_currency_metrics(db_path, stg_table)
        fct_before_count, fct_before_sums = get_currency_metrics(db_path, fct_table)

        self.assertEqual(stg_before_count, EXPECTED_CLEAN_TX_COUNT)
        self.assertEqual(fct_before_count, EXPECTED_CLEAN_TX_COUNT)
        self.assertEqual(stg_before_sums, fct_before_sums)

        # Second incremental dbt run simulating an orchestrated pipeline retry (Incident 1)
        retry_result, retry_run_results = run_dbt_command("run")
        self.assert_dbt_succeeded_cleanly("run", retry_result, retry_run_results)

        stg_after_count, stg_after_sums = get_currency_metrics(db_path, stg_table)
        fct_after_count, fct_after_sums = get_currency_metrics(db_path, fct_table)

        self.assertEqual(
            stg_after_count,
            EXPECTED_CLEAN_TX_COUNT,
            f"{stg_table} row count inflated on retry: {stg_before_count} -> {stg_after_count}",
        )
        self.assertEqual(
            fct_after_count,
            EXPECTED_CLEAN_TX_COUNT,
            f"{fct_table} row count inflated on retry: {fct_before_count} -> {fct_after_count}",
        )
        self.assertEqual(
            stg_after_sums,
            stg_before_sums,
            f"{stg_table} currency totals changed on retry: {stg_before_sums} -> {stg_after_sums}",
        )
        self.assertEqual(
            fct_after_sums,
            fct_before_sums,
            f"{fct_table} currency totals changed on retry: {fct_before_sums} -> {fct_after_sums}",
        )
        self.assertIn("IDR", fct_after_sums)
        self.assertIn("USD", fct_after_sums)
        logger.info(
            "Verified incremental MERGE retry idempotency (%d clean transactions, 0 inflation).",
            fct_after_count,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
