# Retail Data Warehouse — dbt & DuckDB Project

A showcase **Retail Data Warehouse** built with **dbt transformations**, **DuckDB** ([`retail_duckDB_raw.dwh`](retail_duckDB_raw.dwh)) as the analytical data warehouse, and **Apache Airflow** for workflow orchestration.

Designed as a production-style **Medallion ELT platform** (`raw` → `silver` → `snapshots` → `gold` → `mart`) for retail transactions, the project transforms noisy operational extracts into a 100% reconciled Kimball Star Schema, currency-separated serving marts, and recovery-aware observability artifacts ready for both business and technical review.

> **Quick Navigation**
> - **Business & General Reviewers:** [1. Project Purpose and Headline Outcomes](#1-project-purpose-and-headline-outcomes) · [2. Reviewable Deliverables](#2-reviewable-deliverables) · [7. Plain-English Glossary](#7-plain-english-glossary)
> - **Technical Reviewers:** [3. Warehouse Architecture and Core Functionality](#3-warehouse-architecture-and-core-functionality) · [4. Data Quality Governance and Verified Reconciliation](#4-data-quality-governance-and-verified-reconciliation) · [5. Observability, Alerting, and Recovery-Aware Reporting](#5-observability-alerting-and-recovery-aware-reporting) · [6. Automated Quality Assurance Coverage](#6-automated-quality-assurance-coverage)

---

## 1. Project Purpose and Headline Outcomes

### Challenges Addressed
Operational retail exports commonly arrive with **duplicate transactions and customer records**, **missing or negative amounts**, **orphan foreign keys**, **late-arriving record modifications up to 48 hours after transaction time**, **multi-currency portfolios**, and **silent upstream staleness**. Loading raw extracts straight into analytics inflates revenue, breaks dimensional joins, and masks stale data.

This warehouse platform solves those failure modes through four core guarantees:
- **Complete row-level accounting:** Valid records promote to analytics, invalid and duplicate rows are isolated in `silver.quarantine_records` alongside their raw JSON payloads, and every anomaly's lifecycle is version-tracked in SCD Type 2 snapshots.
- **Zero lost revenue from broken references:** Transactions referencing unknown customers (`C99999`) or branches (`B999`) map to explicit **Unknown Member (`-1`)** dimension keys rather than failing joins or disappearing from totals.
- **Strict multi-currency separation:** `IDR` and `USD` transactions remain strictly separated across every Gold fact and serving mart with no synthetic FX assumptions.
- **Continuous operational observability:** Schema fingerprinting, freshness SLA checks, per-run `run_id` alert correlation, and a recovery-aware HTML health dashboard accompany every execution.

### Verified Warehouse Outcomes (`retail_duckDB_raw.dwh`)

| Dimension | Verified Result |
| --- | --- |
| **Bronze → Silver + Quarantine → Gold Reconciliation** | **100% Reconciled** (`0` Bronze→Silver variance, `0` Silver→Gold variance) across `transactions`, `customers`, and `branches` |
| **Clean Gold Transactions (`gold.fct_transactions`)** | **11,747** verified transactions (`12,300` raw − `553` quarantined; `0` join fan-out; `0` NULL keys) |
| **IDR Portfolio (Separated)** | **5,772** tx · **14,558,027,993.00** total amount · **1,950** `SUCCESS` tx (**4,939,545,641** `SUCCESS` amount) |
| **USD Portfolio (Separated)** | **5,975** tx · **15,005,879,867.00** total amount · **2,023** `SUCCESS` tx (**5,043,055,371** `SUCCESS` amount) |
| **Quarantined Records (`silver.quarantine_records`)** | **653** isolated rows (`300` duplicate tx, `172` NULL amount, `81` negative amount, `100` duplicate customers) |
| **SCD Type 2 Anomaly History (`snapshots.*`)** | **836** active tracked anomalies (`708` transactions, `100` customers, `28` branches) |
| **Automated Quality Assurance** | **158 / 158 dbt tests** + **20 / 20 automated Python verification tests** passing (`0` errors) |
| **Incremental Load Idempotency** | Proven **0 duplicate inflation** across repeated incremental `MERGE` executions with a 72-hour lookback window |

---

## 2. Reviewable Deliverables

Inspect the project's pre-generated outputs, architecture blueprint, source dataset, and audit notebooks directly:

| Deliverable | Artifact | Highlights |
| --- | --- | --- |
| **Interactive HTML Observability Dashboard** | [validation_html/dq_observability_report_2026-12-14.html](validation_html/dq_observability_report_2026-12-14.html) | Self-contained offline browser report showing active health status, KPI cards, Medallion reconciliation, separated IDR/USD totals, all 158 dbt test results, quarantine/snapshot summaries, schema hashes, and recovery-aware daily alerts. |
| **Data Quality & Observability Report (PDF)** | [Retail Data Quality & Observability Report.pdf](Retail%20Data%20Quality%20%26%20Observability%20Report.pdf) | Formatted executive summary of warehouse quality checks, anomaly findings, and operational alerting. |
| **Daily Operational Alert Log (CSV)** | [alerts/alerts_2026-12-14.csv](alerts/alerts_2026-12-14.csv) | Append-only 13-column operational alert ledger capturing severity, alert type, summary, recommended actions, and structured `metrics_json` with per-run `run_id` metadata. |
| **Pipeline Architecture Blueprint** | [diagram_architecture/01_Architecture_Pipeline.png](diagram_architecture/01_Architecture_Pipeline.png) | End-to-end visual diagram of the Bronze → Silver → Snapshots → Gold → Marts architecture and observability layer. |
| **Source Retail Dataset (Excel)** | [raw_table_retail.xlsx](raw_table_retail.xlsx) | Multi-sheet retail source workbook (`customers`, `transactions`, `branches`) synchronized into raw CSV inputs. |
| **Audited Profiling & DWH Notebooks** | [explore_audited_analyses.ipynb](explore_audited_analyses.ipynb) · [inspect_DWH.ipynb](inspect_DWH.ipynb) | Executed notebooks profiling raw anomalies and late-arrival lag (57 cells) and inspecting all 5 DuckDB warehouse schemas (54 cells). |

---

## 3. Warehouse Architecture and Core Functionality

![Retail Data Warehouse Architecture](diagram_architecture/01_Architecture_Pipeline.png)

### Five-Schema Medallion Design (`retail_duckDB_raw.dwh`)

All transformations are modeled in dbt (`retail_dwh`) across five dedicated DuckDB schemas:

| Layer / Schema | Objects | Core Functionality |
| --- | --- | --- |
| **Bronze (`raw`)** | `transactions`, `customers`, `branches`, `_ingestion_audit` | Immutable raw landing with automated Excel-to-CSV source synchronization (atomic replacement when newer workbooks arrive). Every row receives lineage metadata (`_row_num`, `_source_file`, `_batch_id`, `_ingested_at`), and each batch logs row counts, column types, and a **16-character SHA-256 `schema_hash`** into `raw._ingestion_audit`. |
| **Silver (`silver`)** | **7 dbt models**: `stg_transactions`, `stg_customers`, `stg_branches`, `quarantine_records`, `stg_mismatched_transactions`, `stg_mismatched_customers`, `stg_mismatched_branches` | Explicit column projection (no `SELECT *`), deterministic deduplication via reusable dbt macros, type/status standardization, incremental `MERGE` with a rolling **72-hour lookback**, quarantine isolation with full `raw_payload_json`, and anomaly staging feeds. |
| **Snapshots (`snapshots`)** | **3 SCD Type 2 tables**: `snap_mismatched_transactions`, `snap_mismatched_customers`, `snap_mismatched_branches` | Tracks the full historical lifecycle (`dbt_valid_from`, `dbt_valid_to`) of every anomalous or quarantined record using `check` strategy with hard-delete invalidation so upstream remediation stays auditable over time. |
| **Gold (`gold`)** | **4 Kimball Star Schema models**: `fct_transactions`, `dim_customer`, `dim_branch`, `dim_date` | Idempotent incremental `MERGE` fact table (`72h` lookback) joined via deterministic positive `BIGINT` surrogate keys. Orphan foreign keys (`C99999`, `B999`) coalesce to **Unknown Member (`-1`)** rows (`dim_customer`: 7,001 rows; `dim_branch`: 31 rows) so zero valid revenue is dropped. `dim_date` provides a 4,018-day calendar spine (`2016-01-01` to `2026-12-31`). |
| **Mart (`mart`)** | **3 serving marts**: `mart_daily_transaction_summary`, `mart_customer_analytics`, `mart_dq_reconciliation_audit` | Pre-aggregated analytical tables strictly segmented by `currency` (`IDR` / `USD`) and event-time `transaction_date`, alongside a live cross-layer reconciliation audit mart validating zero row variance across all entities. |

### Technology Stack & Orchestration

| Component | Role in Platform |
| --- | --- |
| **DuckDB (`2.0.1`)** | Embedded columnar OLAP engine hosting the five-schema analytical warehouse (`retail_duckDB_raw.dwh`). |
| **dbt (`dbt-core 1.12.8`, `dbt-duckdb 1.11.1`)** | Modular SQL transformation layer managing Silver, Gold, and Mart models, reusable macros, SCD Type 2 snapshots, and 158 declarative data quality tests. |
| **Apache Airflow (`2.9.2`)** | Daily workflow orchestrator sequencing 9 stages—source freshness, Bronze ingestion, schema drift gating, dbt transformations, SCD2 snapshots, dbt data validation, mismatch/freshness evaluation, HTML reporting, and automated verification—with retries and failure alerting. |
| **PostgreSQL (`13`)** | Dedicated metadata database backing Apache Airflow scheduling and task state. |
| **Docker Containerization** | Containerized orchestration runtime bundling Airflow services alongside an isolated analytical transformation environment. |

---

## 4. Data Quality Governance and Verified Reconciliation

### Detected Anomalies & Cleansing Policy

| Source Table | Detected Anomaly | Verified Count | Governance & Cleansing Policy |
| --- | --- | ---: | --- |
| `raw.transactions` | Duplicate `transaction_id` | 300 | Deterministic survivorship favoring latest modification timestamp, latest ingestion timestamp, and earliest source row; losing duplicates isolate into `silver.quarantine_records` and `snap_mismatched_transactions`. |
| `raw.transactions` | `NULL` amount (surviving unique tx) | 172 | Excluded from financial totals; isolated in `silver.quarantine_records` (`NULL_AMOUNT`) and versioned in SCD2 snapshots. |
| `raw.transactions` | Negative / `<= 0` amount (surviving unique tx) | 81 | Excluded from financial totals; isolated in `silver.quarantine_records` (`NEGATIVE_AMOUNT`) and versioned in SCD2 snapshots. |
| `raw.transactions` | Broken Customer (`C99999`) or Branch (`B999`) FK | 155 valid tx *(77 cust / 80 branch; 2 both)* | **Retained in Gold** mapped to Unknown Member **`-1`** with explicit anomaly flags (`is_broken_customer_fk`, `is_broken_branch_fk`) and captured in `snap_mismatched_transactions`. |
| `raw.transactions` | Late-arriving modifications (up to 48h lag) | 5,967 clean tx flagged | Absorbed automatically by the 72-hour rolling incremental lookback window with `update_lag_hours` tracking. |
| `raw.customers` | Duplicate `customer_id` (incl. 66 KYC conflicts) | 100 | Winner selected deterministically by `kyc_status` (`VERIFIED > PENDING > REJECTED`), `customer_status` (`ACTIVE > INACTIVE`), latest `registration_date`, and earliest row number; losers quarantined and snapshotted. |
| `raw.branches` | `INACTIVE` branches (`13`), name/city mismatch (`27`), `opening_date > first_tx_date` (`4`) | 28 distinct anomalous branches | All 30 branches retained in `dim_branch` to protect historical transaction joins; governance flags (`is_active`, `has_name_city_mismatch`, `has_tx_before_opening`) attached and all 28 tracked in `snap_mismatched_branches`. |

### Verified Medallion Reconciliation (`mart.mart_dq_reconciliation_audit`)

| Entity | Bronze (`raw.*`) | Silver Clean (`silver.stg_*`) | Quarantine (`silver.quarantine_records`) | Active SCD2 Snapshots (`snapshots.*`) | Gold (`gold.*`) | Unknown Members (`-1`) | Bronze→Silver Var | Silver→Gold Var | Status |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| **`transactions`** | 12,300 | 11,747 | 553 | 708 | 11,747 | 0 | **0** | **0** | `RECONCILED` |
| **`customers`** | 7,100 | 7,000 | 100 | 100 | 7,001 | 1 | **0** | **0** | `RECONCILED` |
| **`branches`** | 30 | 30 | 0 | 28 | 31 | 1 | **0** | **0** | `RECONCILED` |
| **`dim_date`** *(Calendar Spine)* | — | — | — | — | 4,018 | 0 | — | — | `2016–2026` |

> **Enforced Accounting Identities:** `Bronze = Silver Clean + Quarantine` (`12,300 = 11,747 + 553`; `7,100 = 7,000 + 100`; `30 = 30 + 0`) and `Silver Clean = Gold − Unknown Members`.

### Verified Gold Financial Summary (Strict Currency Separation)

| Currency | Valid Tx | Total Valid Amount | Avg Amount | `SUCCESS` Tx | `SUCCESS` Amount | Fraud-Flagged Tx | Broken Cust / Branch FK |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **IDR** | 5,772 | 14,558,027,993.00 | 2,522,180.87 | 1,950 | 4,939,545,641 | 2,880 | 47 / 41 |
| **USD** | 5,975 | 15,005,879,867.00 | 2,511,444.33 | 2,023 | 5,043,055,371 | 2,982 | 30 / 39 |
| **Total Tx Count** | **11,747** | *(Never summed across currencies)* | — | **3,973** | *(Never summed across currencies)* | **5,862** | **77 / 80** |

### Key Analytical Design Choices
- **Strict currency separation (no synthetic FX rates):** Because source extracts contain no official historical exchange rate table and `IDR` / `USD` amounts sit on different scales, every Gold and Mart monetary metric groups strictly by `currency`.
- **Deterministic customer survivorship:** When duplicate `customer_id` records carry conflicting verification attributes, deterministic business-priority ordering selects a single authoritative Gold record while preserving all losing records in quarantine and SCD Type 2 snapshots.
- **Event-time reporting:** Serving marts aggregate on `transaction_date` rather than processing timestamps so late-arriving status changes adjust the true business event date cleanly inside the 72-hour lookback window.

---

## 5. Observability, Alerting, and Recovery-Aware Reporting

### Proactive Quality & Freshness Controls
The observability layer monitors four complementary dimensions on every pipeline cycle:
1. **Source Freshness SLA Monitoring:** Evaluates source file availability and modification recency against a 24-hour freshness threshold, separating missing feeds (`CRITICAL`) from delayed arrivals (`WARNING`).
2. **SHA-256 Schema Drift Detection:** Compares incoming Bronze column definitions against `raw._ingestion_audit` fingerprints—blocking breaking removals or type changes (`CRITICAL`) while flagging additive or reordered columns (`WARNING`).
3. **Reconciliation & Anomaly Auditing:** Verifies zero cross-layer variance in `mart.mart_dq_reconciliation_audit` and emits structured summaries of quarantined rows and active SCD Type 2 anomalies with sample primary keys.
4. **Warehouse Freshness Lag Monitoring:** Measures both ingestion recency and business event-time (`MAX(transaction_date)`) lag in `gold.fct_transactions` to catch silent stale re-uploads even when ingestion succeeds cleanly.

| Failure Mode | Source File Recency | Warehouse Ingestion Recency | Event-Time `MAX(transaction_date)` | Operational Signal |
| --- | --- | --- | --- | --- |
| **Upstream Source Delay** | Missing or `> 24h` old | Blocked / not ingested | Unchanged | `SOURCE_DELAY` → Upstream source owner |
| **Pipeline or Schema Failure** | Fresh (`< 24h`) | Task failed (`_ingested_at` lags) | Unchanged | `JOB_FAILURE` / `SCHEMA_DRIFT` / `PIPELINE_FAILURE` → Data Engineering |
| **Silent Stale Source** | Fresh (`< 24h`, re-sent old export) | Fresh (`_ingested_at` current) | Stagnant (`> 24h` lag) | `DATA_FRESHNESS_BREACH` → Proactive alert before BI consumers see stale metrics |

### Append-Only 13-Column Alert Log & Per-Run `run_id` Correlation
Operational alerts append to daily CSV ledgers (`alerts/alerts_YYYY-MM-DD.csv`, latest: [alerts/alerts_2026-12-14.csv](alerts/alerts_2026-12-14.csv)) using a standardized **13-column contract**:
`alert_id`, `timestamp_utc`, `alert_date`, `environment`, `severity`, `alert_type`, `incident_ref`, `dag_id`, `task_id`, `summary`, `metrics_json`, `recommended_action`, `webhook_target`.

Every execution propagates a unique **`run_id`** embedded inside each alert's `metrics_json` payload, enabling exact run-level correlation across alerts and reports without altering the 13-column CSV schema.

| Alert Signal | Severity | Condition Monitored |
| --- | --- | --- |
| `SOURCE_DELAY` | `CRITICAL` / `WARNING` | Missing source feed (`CRITICAL`) or file arrival exceeding the 24-hour freshness SLA (`WARNING`). |
| `SCHEMA_DRIFT` | `CRITICAL` / `WARNING` | Bronze SHA-256 schema fingerprint change: dropped or re-typed columns (`CRITICAL`) vs. additive or reordered columns (`WARNING`). |
| `JOB_FAILURE` | `CRITICAL` | Ingestion error or orchestrated workflow task failure captured via failure callbacks. |
| `PIPELINE_FAILURE` | `CRITICAL` | Runtime failure or non-zero cross-layer reconciliation variance in `mart.mart_dq_reconciliation_audit`. |
| `MISMATCHED_DATA_DETECTED` | `WARNING` | Active quarantined records (`653`) or SCD Type 2 mismatch snapshot entries (`836`), including category breakdowns and sample keys. |
| `DATA_FRESHNESS_BREACH` | `WARNING` / `CRITICAL` | Gold `fct_transactions` business-event lag exceeding 24 hours (`WARNING`), or empty fact table / ingestion lag exceeding 48 hours (`CRITICAL`). |

### Recovery-Aware HTML Observability Dashboard
Each execution publishes a self-contained, zero-CDN HTML report (`validation_html/dq_observability_report_YYYY-MM-DD.html`, latest: [validation_html/dq_observability_report_2026-12-14.html](validation_html/dq_observability_report_2026-12-14.html)) structured around:
- **Executive Header & KPI Banner:** Displays run metadata (including `Run ID`), active health badge (`HEALTHY` / `WARNING` / `CRITICAL`), reconciliation status, dbt test pass rate (`158/158`), quarantine count (`653`), active SCD2 mismatches (`836`), Gold transaction volume (`11,747`), and operational alert totals.
- **7 Structured Audit Sections:** (1) Medallion Reconciliation Matrix, (2) Separated IDR/USD Totals & Freshness Lags, (3) Complete dbt Execution & Test Results (failures sorted first), (4) Quarantine Breakdown, (5) SCD Type 2 Mismatch Snapshots, (6) Bronze Schema Governance (`raw._ingestion_audit` hashes), and (7) Daily Operational Alerts History.
- **Recovery-Aware Classification (`ACTIVE` vs. `RECOVERED`):** Because daily alert CSV files remain append-only for audit completeness, Section 7 preserves every alert recorded that day and badges each entry as either **`ACTIVE`** or **`RECOVERED`**. Once a later run completes cleanly with passing dbt tests and reconciled marts, earlier transient execution errors (`PIPELINE_FAILURE` or `JOB_FAILURE`, such as lock conflicts or retried failures from a prior `run_id`) transition to **`RECOVERED`**. The top-level health badge and Operational Alerts KPI card reflect current **active** health, while unresolved `CRITICAL` conditions (`SCHEMA_DRIFT`, `DATA_FRESHNESS_BREACH`, current-run failures, or reconciliation mismatches) stay **`ACTIVE`** and keep overall health at `CRITICAL`.

---

## 6. Automated Quality Assurance Coverage

- **158 dbt Data Quality Tests (`158 / 158` passing):**
  - **Generic schema assertions:** Comprehensive `unique`, `not_null`, `accepted_values`, and foreign-key `relationships` checks across Bronze sources, Silver staging and quarantine models, SCD Type 2 snapshots, Gold Star Schema keys, and Serving Marts.
  - **3 cross-layer singular integrity tests:**
    - *Bronze-to-Gold reconciliation:* Asserts zero row-count and per-currency monetary variance across Bronze, Silver, Quarantine, and Gold.
    - *Zero join fan-out:* Confirms dimensional joins and marts never introduce phantom rows or revenue inflation.
    - *Snapshot completeness:* Verifies every quarantined and anomalous record is captured inside active SCD Type 2 snapshots.
- **20 Automated Python Verification Tests (`20 / 20` passing):**
  - Validates configuration loading hygiene, atomic Excel-to-CSV synchronization, Bronze lineage & SHA-256 schema auditing, incremental `MERGE` retry idempotency (`0` duplicate inflation), exact warehouse reconciliation and Unknown Member integrity, 13-column CSV alerting with `run_id` correlation, recovery-aware alert classification (`ACTIVE` vs. `RECOVERED`), HTML observability rendering, and container/orchestration contracts.

---

## 7. Glossary

| Term | Intepretation |
| --- | --- |
| **Medallion Architecture (`raw` → `silver` → `gold` → `mart`)** | Organizing warehouse data in progressive quality stages: **`raw` (Bronze)** preserves unmodified source exports; **`silver`** cleans, standardizes, and deduplicates; **`gold`** models a clean Star Schema; **`mart`** serves pre-aggregated business KPIs. |
| **Quarantine (`silver.quarantine_records`)** | A holding table for invalid or duplicate source rows (e.g., negative/NULL amounts or duplicate IDs). Bad rows stay out of financial totals without ever being silently deleted, allowing 100% row-level auditability. |
| **SCD Type 2 Snapshot (`snapshots.snap_mismatched_*`)** | Slowly Changing Dimension Type 2—an automatic historical log with `dbt_valid_from` and `dbt_valid_to` timestamps showing when each data anomaly appeared, changed, or was resolved upstream. |
| **Unknown Member (`-1`)** | A dedicated `UNKNOWN` placeholder row in `dim_customer` and `dim_branch`. Valid transactions with unrecognized IDs (`C99999`, `B999`) link to `-1` so valid revenue is preserved with zero `NULL` joins. |
| **Idempotent `MERGE`** | An "update if present, otherwise insert" load rule ensuring repeated runs over the same time window produce identical row counts and revenue totals with zero duplicate inflation. |
| **Join Fan-Out** | A reporting distortion where joining transactions against a dimension with duplicate keys multiplies rows, silently inflating transaction counts and revenue. |
| **Schema Drift** | Unexpected structural changes in upstream exports—such as dropped, added, renamed, or re-typed columns—that are detected automatically via SHA-256 schema fingerprints. |
| **Recovery-Aware Reporting (`ACTIVE` vs. `RECOVERED`)** | Separating ongoing issues (`ACTIVE`) from earlier transient job failures superseded by a clean, reconciled run (`RECOVERED`), preserving the full daily audit trail without leaving dashboards stuck on stale `CRITICAL` badges. |
