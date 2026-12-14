"""Read-only DWH reconciliation, join fan-out, SCD2 snapshot, and mart audit tests."""

import logging
import os
import unittest
from pathlib import Path
import duckdb
from scripts.env_loader import load_env
from scripts.logger import setup_logging

load_env()
setup_logging()

logger = logging.getLogger(__name__)

SCD2_COLUMNS = ["dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to"]


class TestDwhReconciliationAndSnapshots(unittest.TestCase):
    """Verify full Medallion reconciliation, zero fan-out, SCD2 snapshots, and marts."""

    @classmethod
    def setUpClass(cls):
        load_env()
        cls.db_path = Path(os.getenv("DUCKDB_PATH"))
        cls.raw_schema = os.getenv("DBT_RAW_SCHEMA")
        cls.silver_schema = os.getenv("DBT_SILVER_SCHEMA")
        cls.gold_schema = os.getenv("DBT_GOLD_SCHEMA")
        cls.mart_schema = os.getenv("DBT_MART_SCHEMA")
        cls.snapshot_schema = os.getenv("DBT_SNAPSHOT_SCHEMA")
        cls.con = duckdb.connect(str(cls.db_path), read_only=True)
        logger.info("Opened read-only DuckDB connection to %s", cls.db_path)

    @classmethod
    def tearDownClass(cls):
        cls.con.close()
        logger.info("Closed read-only DuckDB connection.")

    def test_required_schemas_and_tables_exist(self):
        expected_tables = {
            self.raw_schema: {
                "transactions",
                "customers",
                "branches",
                "_ingestion_audit",
            },
            self.silver_schema: {
                "stg_transactions",
                "stg_customers",
                "stg_branches",
                "quarantine_records",
                "stg_mismatched_transactions",
                "stg_mismatched_customers",
                "stg_mismatched_branches",
            },
            self.snapshot_schema: {
                "snap_mismatched_transactions",
                "snap_mismatched_customers",
                "snap_mismatched_branches",
            },
            self.gold_schema: {
                "dim_customer",
                "dim_branch",
                "dim_date",
                "fct_transactions",
            },
            self.mart_schema: {
                "mart_daily_transaction_summary",
                "mart_customer_analytics",
                "mart_dq_reconciliation_audit",
            },
        }

        rows = self.con.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
            """
        ).fetchall()
        actual_by_schema = {}
        for schema_name, table_name in rows:
            actual_by_schema.setdefault(schema_name, set()).add(table_name)

        for schema_name, required_tables in expected_tables.items():
            self.assertIn(
                schema_name,
                actual_by_schema,
                f"Required schema '{schema_name}' missing from {self.db_path.name}",
            )
            missing = required_tables - actual_by_schema[schema_name]
            self.assertEqual(
                missing,
                set(),
                f"Missing tables in schema '{schema_name}': {sorted(missing)}",
            )

    def test_exact_bronze_silver_quarantine_gold_row_reconciliation(self):
        raw_tx = self.con.execute(
            f"SELECT COUNT(*) FROM {self.raw_schema}.transactions"
        ).fetchone()[0]
        stg_tx = self.con.execute(
            f"SELECT COUNT(*) FROM {self.silver_schema}.stg_transactions"
        ).fetchone()[0]
        quarantine_tx = self.con.execute(
            f"""
            SELECT COUNT(*) FROM {self.silver_schema}.quarantine_records
            WHERE source_table = '{self.raw_schema}.transactions'
            """
        ).fetchone()[0]
        fct_tx = self.con.execute(
            f"SELECT COUNT(*) FROM {self.gold_schema}.fct_transactions"
        ).fetchone()[0]

        self.assertEqual(raw_tx, 12300)
        self.assertEqual(stg_tx, 11747)
        self.assertEqual(quarantine_tx, 553)
        self.assertEqual(raw_tx, stg_tx + quarantine_tx)
        self.assertEqual(stg_tx, fct_tx)

        raw_cust = self.con.execute(
            f"SELECT COUNT(*) FROM {self.raw_schema}.customers"
        ).fetchone()[0]
        stg_cust = self.con.execute(
            f"SELECT COUNT(*) FROM {self.silver_schema}.stg_customers"
        ).fetchone()[0]
        quarantine_cust = self.con.execute(
            f"""
            SELECT COUNT(*) FROM {self.silver_schema}.quarantine_records
            WHERE source_table = '{self.raw_schema}.customers'
            """
        ).fetchone()[0]
        dim_cust = self.con.execute(
            f"SELECT COUNT(*) FROM {self.gold_schema}.dim_customer"
        ).fetchone()[0]

        self.assertEqual(raw_cust, 7100)
        self.assertEqual(stg_cust, 7000)
        self.assertEqual(quarantine_cust, 100)
        self.assertEqual(raw_cust, stg_cust + quarantine_cust)
        self.assertEqual(dim_cust, 7001)

        raw_branch = self.con.execute(
            f"SELECT COUNT(*) FROM {self.raw_schema}.branches"
        ).fetchone()[0]
        stg_branch = self.con.execute(
            f"SELECT COUNT(*) FROM {self.silver_schema}.stg_branches"
        ).fetchone()[0]
        quarantine_branch = self.con.execute(
            f"""
            SELECT COUNT(*) FROM {self.silver_schema}.quarantine_records
            WHERE source_table = '{self.raw_schema}.branches'
            """
        ).fetchone()[0]
        dim_branch = self.con.execute(
            f"SELECT COUNT(*) FROM {self.gold_schema}.dim_branch"
        ).fetchone()[0]

        self.assertEqual(raw_branch, 30)
        self.assertEqual(stg_branch, 30)
        self.assertEqual(quarantine_branch, 0)
        self.assertEqual(dim_branch, 31)
        logger.info(
            "Verified exact row reconciliation (tx=%d, customers=%d, branches=%d).",
            fct_tx,
            stg_cust,
            stg_branch,
        )

    def test_zero_join_fanout_and_unknown_members(self):
        # Verify zero NULL surrogate keys in Gold fact table
        null_sks = self.con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE customer_sk IS NULL) AS null_cust,
                COUNT(*) FILTER (WHERE branch_sk IS NULL) AS null_branch,
                COUNT(*) FILTER (WHERE date_sk IS NULL) AS null_date
            FROM {self.gold_schema}.fct_transactions
            """
        ).fetchone()
        self.assertEqual(null_sks, (0, 0, 0), f"NULL surrogate keys found: {null_sks}")

        # Verify Unknown Member (-1) exists in dim_customer and dim_branch
        unknown_cust = self.con.execute(
            f"""
            SELECT customer_sk, customer_id, is_unknown_member
            FROM {self.gold_schema}.dim_customer
            WHERE customer_sk = -1
            """
        ).fetchall()
        self.assertEqual(unknown_cust, [(-1, "UNKNOWN", True)])

        unknown_branch = self.con.execute(
            f"""
            SELECT branch_sk, branch_id, is_unknown_member
            FROM {self.gold_schema}.dim_branch
            WHERE branch_sk = -1
            """
        ).fetchall()
        self.assertEqual(unknown_branch, [(-1, "UNKNOWN", True)])

        # Verify broken FKs C99999 and B999 route cleanly to Unknown Member -1
        broken_cust_rows = self.con.execute(
            f"""
            SELECT DISTINCT customer_id, customer_sk
            FROM {self.gold_schema}.fct_transactions
            WHERE is_broken_customer_fk
            """
        ).fetchall()
        self.assertEqual(broken_cust_rows, [("C99999", -1)])

        broken_branch_rows = self.con.execute(
            f"""
            SELECT DISTINCT branch_id, branch_sk
            FROM {self.gold_schema}.fct_transactions
            WHERE is_broken_branch_fk
            """
        ).fetchall()
        self.assertEqual(broken_branch_rows, [("B999", -1)])

        # Incident 2 proof: star-schema join preserves exact 11,747 rows & exact currency sums
        base_by_currency = self.con.execute(
            f"""
            SELECT currency, COUNT(*) AS tx_cnt, SUM(amount) AS total_amount
            FROM {self.gold_schema}.fct_transactions
            GROUP BY currency
            ORDER BY currency
            """
        ).fetchall()

        joined_by_currency = self.con.execute(
            f"""
            SELECT f.currency, COUNT(*) AS tx_cnt, SUM(f.amount) AS total_amount
            FROM {self.gold_schema}.fct_transactions AS f
            INNER JOIN {self.gold_schema}.dim_customer AS c
                ON f.customer_sk = c.customer_sk
            INNER JOIN {self.gold_schema}.dim_branch AS b
                ON f.branch_sk = b.branch_sk
            INNER JOIN {self.gold_schema}.dim_date AS d
                ON f.date_sk = d.date_sk
            GROUP BY f.currency
            ORDER BY f.currency
            """
        ).fetchall()

        self.assertEqual(
            joined_by_currency,
            base_by_currency,
            f"Join fan-out or drop detected: base={base_by_currency}, joined={joined_by_currency}",
        )
        currencies = [row[0] for row in joined_by_currency]
        self.assertEqual(currencies, ["IDR", "USD"])
        self.assertEqual(sum(row[1] for row in joined_by_currency), 11747)

    def test_scd2_mismatch_snapshots_retain_all_anomalies(self):
        snapshot_expectations = {
            "snap_mismatched_transactions": 708,
            "snap_mismatched_customers": 100,
            "snap_mismatched_branches": 28,
        }

        for snap_table, expected_active_rows in snapshot_expectations.items():
            fq_snap = f"{self.snapshot_schema}.{snap_table}"
            col_names = [row[0] for row in self.con.execute(f"DESCRIBE {fq_snap}").fetchall()]
            for scd_col in SCD2_COLUMNS:
                self.assertIn(
                    scd_col,
                    col_names,
                    f"{fq_snap} missing SCD Type 2 column {scd_col}",
                )

            active_count = self.con.execute(
                f"SELECT COUNT(*) FROM {fq_snap} WHERE dbt_valid_to IS NULL"
            ).fetchone()[0]
            self.assertEqual(
                active_count,
                expected_active_rows,
                f"{fq_snap} expected {expected_active_rows} active rows, got {active_count}",
            )

            total_count = self.con.execute(
                f"SELECT COUNT(*) FROM {fq_snap}"
            ).fetchone()[0]
            self.assertGreaterEqual(total_count, active_count)

            non_null_scd_ids = self.con.execute(
                f"SELECT COUNT(*) FROM {fq_snap} WHERE dbt_scd_id IS NOT NULL AND dbt_valid_from IS NOT NULL"
            ).fetchone()[0]
            self.assertEqual(non_null_scd_ids, total_count)

            active_non_null_scd_ids = self.con.execute(
                f"SELECT COUNT(*) FROM {fq_snap} WHERE dbt_valid_to IS NULL AND dbt_scd_id IS NOT NULL AND dbt_valid_from IS NOT NULL"
            ).fetchone()[0]
            self.assertEqual(active_non_null_scd_ids, active_count)

        # Verify transaction mismatch categories cover duplicates (300), invalid amounts (253), and broken FKs (155)
        tx_categories = dict(
            self.con.execute(
                f"""
                SELECT mismatch_category, COUNT(*)
                FROM {self.snapshot_schema}.snap_mismatched_transactions
                WHERE dbt_valid_to IS NULL
                GROUP BY mismatch_category
                """
            ).fetchall()
        )
        self.assertEqual(
            tx_categories,
            {"DUPLICATE": 300, "INVALID_AMOUNT": 253, "BROKEN_FK": 155},
        )

        # Verify 0 quarantined rows or broken FKs are missing from snapshots
        missing_quarantined_tx = self.con.execute(
            f"""
            SELECT COUNT(*)
            FROM {self.silver_schema}.quarantine_records AS q
            LEFT JOIN {self.snapshot_schema}.snap_mismatched_transactions AS s
                ON q.record_pk = s.transaction_id
               AND q._row_num = s._row_num
               AND s.dbt_valid_to IS NULL
            WHERE q.source_table = '{self.raw_schema}.transactions'
              AND s.mismatch_key IS NULL
            """
        ).fetchone()[0]
        self.assertEqual(missing_quarantined_tx, 0)

        missing_broken_fk_tx = self.con.execute(
            f"""
            SELECT COUNT(*)
            FROM {self.gold_schema}.fct_transactions AS f
            LEFT JOIN {self.snapshot_schema}.snap_mismatched_transactions AS s
                ON f.transaction_id = s.transaction_id
               AND s.mismatch_category = 'BROKEN_FK'
               AND s.dbt_valid_to IS NULL
            WHERE (f.is_broken_customer_fk OR f.is_broken_branch_fk)
              AND s.mismatch_key IS NULL
            """
        ).fetchone()[0]
        self.assertEqual(missing_broken_fk_tx, 0)

    def test_marts_reconcile_100_percent_to_gold_by_currency(self):
        gold_by_currency = self.con.execute(
            f"""
            SELECT currency, COUNT(*) AS tx_cnt, SUM(amount) AS total_amount
            FROM {self.gold_schema}.fct_transactions
            GROUP BY currency
            ORDER BY currency
            """
        ).fetchall()

        daily_mart_by_currency = self.con.execute(
            f"""
            SELECT currency, SUM(tx_count) AS tx_cnt, SUM(total_amount) AS total_amount
            FROM {self.mart_schema}.mart_daily_transaction_summary
            GROUP BY currency
            ORDER BY currency
            """
        ).fetchall()

        customer_mart_by_currency = self.con.execute(
            f"""
            SELECT currency, SUM(tx_count) AS tx_cnt, SUM(total_amount) AS total_amount
            FROM {self.mart_schema}.mart_customer_analytics
            GROUP BY currency
            ORDER BY currency
            """
        ).fetchall()

        self.assertEqual([r[0] for r in gold_by_currency], ["IDR", "USD"])
        self.assertEqual(
            daily_mart_by_currency,
            gold_by_currency,
            "mart_daily_transaction_summary does not reconcile 100% to gold.fct_transactions",
        )
        self.assertEqual(
            customer_mart_by_currency,
            gold_by_currency,
            "mart_customer_analytics does not reconcile 100% to gold.fct_transactions",
        )

        # Verify mart_dq_reconciliation_audit reports RECONCILED with zero variance for all 3 entities
        audit_rows = self.con.execute(
            f"""
            SELECT entity_name, bronze_to_silver_variance, silver_to_gold_variance,
                   reconciliation_status
            FROM {self.mart_schema}.mart_dq_reconciliation_audit
            ORDER BY entity_name
            """
        ).fetchall()
        self.assertEqual(
            audit_rows,
            [
                ("branches", 0, 0, "RECONCILED"),
                ("customers", 0, 0, "RECONCILED"),
                ("transactions", 0, 0, "RECONCILED"),
            ],
        )
        logger.info("Verified mart reconciliation and RECONCILED audit status for all entities.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
