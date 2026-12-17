"""
main.py

Automated Executive KPI & Board Reporting Engine

Pipeline:
1. Check source files.
2. Ingest, clean, validate and quarantine transactions.
3. Load cleaned transactions into MySQL.
4. Populate dimensional reporting tables from fact_transactions (inside main.py).
5. Calculate KPIs.
6. Save KPI results.
7. Generate executive commentary.
8. Generate the Power BI Project (PBIP) from the populated MySQL reporting schema.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from collections.abc import Mapping

import config

from src.ingest import run_ingestion
from src.database_loader import (
    find_project_root,
    get_database_connection,
    load_database_settings,
    load_transactions_to_database,
    synchronize_transaction_classifications,
)
from src.kpi_analytics import calculate_all_kpis, save_kpi_results
from src.scaffold_pbip import run_scaffold_pbip


logger = logging.getLogger("executive_kpi_pipeline")


class ReportingLoadError(RuntimeError):
    """Raised when reporting tables cannot be populated safely."""


# Keep this expression aligned with kpi_analytics.OPERATIONAL_ADJUSTMENT_PATTERN.
# Verify it against the complete KPI module before treating return classification
# as an exact match to the standalone KPI calculation.
OPERATIONAL_ADJUSTMENT_SQL = (
    r"incorrectly put back into stock|damages?|samples?|unsaleable|destroyed|"
    r"stock check|oopsy?|adjustment|wet pallet|wrongly coded|missing|lost|"
    r"crushed|smashed|damaged"
)


def _reporting_scalar(cursor, sql: str) -> int:
    cursor.execute(sql)
    row = cursor.fetchone()
    return int(row[0] or 0)


def populate_reporting_tables(project_root=None) -> dict[str, int]:
    """Populate reporting dimensions and fact_actuals from existing transactions.

    This is idempotent and never deletes or reloads fact_transactions. Reporting
    changes are committed together after row-count and relationship checks pass.
    """
    root = find_project_root(project_root)
    settings, _ = load_database_settings(root)
    connection = None
    cursor = None
    lock_name = f"{settings.database}.reporting.populate"
    lock_acquired = False
    transaction_started = False

    try:
        connection = get_database_connection(settings)
        cursor = connection.cursor()

        cursor.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
        lock_result = cursor.fetchone()
        if not lock_result or lock_result[0] != 1:
            raise ReportingLoadError(
                "Another reporting-table population process is already running."
            )
        lock_acquired = True

        source_count = _reporting_scalar(
            cursor, "SELECT COUNT(*) FROM fact_transactions"
        )
        if source_count == 0:
            raise ReportingLoadError(
                "fact_transactions is empty; load source transactions first."
            )

        # mysql.connector uses autocommit=False here. The preceding SELECT
        # statements (including GET_LOCK and COUNT) may already have opened
        # an implicit transaction. Close that read transaction before starting
        # the explicit reporting transaction. GET_LOCK is session-scoped and
        # remains held across COMMIT.
        connection.commit()
        connection.start_transaction()
        transaction_started = True

        # 1. One date-dimension row per distinct transaction date.
        cursor.execute(
            """
            INSERT INTO dim_date (
                date_key, full_date, calendar_year, calendar_quarter,
                calendar_month, month_name, day_of_month, day_name,
                day_of_week, is_weekend
            )
            SELECT DISTINCT
                CAST(DATE_FORMAT(DATE(invoice_date), '%Y%m%d') AS UNSIGNED),
                DATE(invoice_date), YEAR(invoice_date), QUARTER(invoice_date),
                MONTH(invoice_date), MONTHNAME(invoice_date),
                DAYOFMONTH(invoice_date), DAYNAME(invoice_date),
                DAYOFWEEK(invoice_date),
                CASE WHEN DAYOFWEEK(invoice_date) IN (1, 7) THEN 1 ELSE 0 END
            FROM fact_transactions
            WHERE TRUE
            ON DUPLICATE KEY UPDATE
                full_date = VALUES(full_date),
                calendar_year = VALUES(calendar_year),
                calendar_quarter = VALUES(calendar_quarter),
                calendar_month = VALUES(calendar_month),
                month_name = VALUES(month_name),
                day_of_month = VALUES(day_of_month),
                day_name = VALUES(day_name),
                day_of_week = VALUES(day_of_week),
                is_weekend = VALUES(is_weekend)
            """
        )

        # 2. Geography dimension.
        cursor.execute(
            """
            INSERT INTO dim_geography (country)
            SELECT DISTINCT TRIM(country)
            FROM fact_transactions
            WHERE country IS NOT NULL AND TRIM(country) <> ''
            ON DUPLICATE KEY UPDATE country = VALUES(country)
            """
        )

        # 3. Customer cohort: first positive, non-cancelled transaction date.
        cursor.execute(
            """
            INSERT INTO dim_customer_cohort (
                customer_id, cohort_date_key, cohort_year, cohort_month
            )
            SELECT
                t.customer_id,
                CAST(DATE_FORMAT(MIN(DATE(t.invoice_date)), '%Y%m%d') AS UNSIGNED),
                YEAR(MIN(DATE(t.invoice_date))),
                MONTH(MIN(DATE(t.invoice_date)))
            FROM fact_transactions AS t
            WHERE t.customer_id IS NOT NULL
              AND TRIM(t.customer_id) <> ''
              AND t.quantity > 0
              AND t.is_cancelled = 0
            GROUP BY t.customer_id
            ON DUPLICATE KEY UPDATE
                cohort_date_key = IF(
                    dim_customer_cohort.cohort_date_key IS NULL,
                    VALUES(cohort_date_key),
                    LEAST(dim_customer_cohort.cohort_date_key,
                          VALUES(cohort_date_key))
                ),
                cohort_year = YEAR(STR_TO_DATE(CAST(
                    IF(dim_customer_cohort.cohort_date_key IS NULL,
                       VALUES(cohort_date_key),
                       LEAST(dim_customer_cohort.cohort_date_key,
                             VALUES(cohort_date_key))) AS CHAR), '%Y%m%d')),
                cohort_month = MONTH(STR_TO_DATE(CAST(
                    IF(dim_customer_cohort.cohort_date_key IS NULL,
                       VALUES(cohort_date_key),
                       LEAST(dim_customer_cohort.cohort_date_key,
                             VALUES(cohort_date_key))) AS CHAR), '%Y%m%d'))
            """
        )

        # 4. One reporting fact row per source transaction.
        cursor.execute(
            """
            INSERT INTO fact_actuals (
                transaction_id, date_key, geography_key, customer_key,
                invoice_no, stock_code, quantity, gross_sales_value,
                return_value, net_revenue, transaction_type,
                is_cancelled, is_return
            )
            SELECT
                t.transaction_id,
                CAST(DATE_FORMAT(DATE(t.invoice_date), '%Y%m%d') AS UNSIGNED),
                g.geography_key,
                c.customer_key,
                t.invoice_no,
                t.stock_code,
                t.quantity,
                CASE WHEN t.quantity > 0 AND t.is_cancelled = 0
                     THEN t.transaction_value ELSE 0 END,
                CASE
                    WHEN t.is_cancelled = 0
                     AND (t.is_return = 1 OR LOWER(t.transaction_type) IN
                          ('return', 'returned', 'refund', 'refunded', 'credit'))
                     AND t.transaction_value <> 0
                     AND t.customer_id IS NOT NULL
                     AND TRIM(t.customer_id) <> ''
                     AND COALESCE(t.description, '') NOT REGEXP %s
                    THEN ABS(t.transaction_value) ELSE 0
                END,
                CASE
                    WHEN t.is_cancelled = 0 AND t.quantity > 0
                    THEN t.transaction_value
                    WHEN t.is_cancelled = 0
                     AND (t.is_return = 1 OR LOWER(t.transaction_type) IN
                          ('return', 'returned', 'refund', 'refunded', 'credit'))
                     AND t.transaction_value <> 0
                     AND t.customer_id IS NOT NULL
                     AND TRIM(t.customer_id) <> ''
                     AND COALESCE(t.description, '') NOT REGEXP %s
                    THEN -ABS(t.transaction_value)
                    WHEN t.is_cancelled = 1 AND t.quantity < 0
                    THEN -ABS(t.transaction_value)
                    ELSE 0
                END,
                t.transaction_type,
                t.is_cancelled,
                CASE
                    WHEN t.is_cancelled = 0
                     AND (t.is_return = 1 OR LOWER(t.transaction_type) IN
                          ('return', 'returned', 'refund', 'refunded', 'credit'))
                     AND t.transaction_value <> 0
                     AND t.customer_id IS NOT NULL
                     AND TRIM(t.customer_id) <> ''
                     AND COALESCE(t.description, '') NOT REGEXP %s
                    THEN 1 ELSE 0
                END
            FROM fact_transactions AS t
            LEFT JOIN dim_geography AS g ON g.country = TRIM(t.country)
            LEFT JOIN dim_customer_cohort AS c ON c.customer_id = t.customer_id
            ON DUPLICATE KEY UPDATE
                date_key = VALUES(date_key),
                geography_key = VALUES(geography_key),
                customer_key = VALUES(customer_key),
                invoice_no = VALUES(invoice_no),
                stock_code = VALUES(stock_code),
                quantity = VALUES(quantity),
                gross_sales_value = VALUES(gross_sales_value),
                return_value = VALUES(return_value),
                net_revenue = VALUES(net_revenue),
                transaction_type = VALUES(transaction_type),
                is_cancelled = VALUES(is_cancelled),
                is_return = VALUES(is_return)
            """,
            (OPERATIONAL_ADJUSTMENT_SQL,) * 3,
        )

        # 5. Reconcile before commit; roll back reporting changes on mismatch.
        actuals_count = _reporting_scalar(
            cursor, "SELECT COUNT(*) FROM fact_actuals"
        )
        missing_actuals = _reporting_scalar(
            cursor,
            """
            SELECT COUNT(*) FROM fact_transactions AS t
            LEFT JOIN fact_actuals AS a ON a.transaction_id = t.transaction_id
            WHERE a.transaction_id IS NULL
            """,
        )
        orphan_dates = _reporting_scalar(
            cursor,
            """
            SELECT COUNT(*) FROM fact_actuals AS a
            LEFT JOIN dim_date AS d ON d.date_key = a.date_key
            WHERE d.date_key IS NULL
            """,
        )
        if (actuals_count != source_count or missing_actuals != 0
                or orphan_dates != 0):
            raise ReportingLoadError(
                "Reporting reconciliation failed: "
                f"source_transactions={source_count:,}, "
                f"fact_actuals={actuals_count:,}, "
                f"missing_actuals={missing_actuals:,}, "
                f"orphan_dates={orphan_dates:,}."
            )

        connection.commit()
        transaction_started = False
        result = {
            "source_transactions": source_count,
            "dim_date": _reporting_scalar(cursor, "SELECT COUNT(*) FROM dim_date"),
            "dim_geography": _reporting_scalar(
                cursor, "SELECT COUNT(*) FROM dim_geography"
            ),
            "dim_customer_cohort": _reporting_scalar(
                cursor, "SELECT COUNT(*) FROM dim_customer_cohort"
            ),
            "fact_actuals": actuals_count,
            "missing_actuals": missing_actuals,
            "orphan_dates": orphan_dates,
        }
        logger.info("Reporting tables populated and reconciled: %s", result)
        return result

    except Exception:
        if connection is not None and transaction_started:
            connection.rollback()
        logger.exception("Reporting-table population failed")
        raise

    finally:
        if cursor is not None and lock_acquired:
            try:
                cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                cursor.fetchone()
            except Exception:
                logger.warning("Could not release reporting loader lock", exc_info=True)
        if cursor is not None:
            cursor.close()
        if connection is not None:
            connection.close()


def configure_logging() -> None:
    log_dir = Path(getattr(config, "LOG_DIR", config.BASE_DIR / "logs"))
    log_dir.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_dir / "pipeline.log", encoding="utf-8"),
        ],
        force=True,
    )


def create_output_directories() -> None:
    for directory in (
        config.PROCESSED_DATA_DIR,
        config.QUARANTINE_DIR,
        config.REPORT_DIR,
    ):
        Path(directory).mkdir(parents=True, exist_ok=True)


def check_source_files() -> None:
    """Check source CSV files in data/raw, with data/ as fallback."""
    search_dirs = (Path(config.RAW_DATA_DIR), Path(config.DATA_DIR))
    required_filenames = (
        "online_retail_II_2009_2010.csv",
        "online_retail_II_2010_2011.csv",
    )

    missing = []
    for filename in required_filenames:
        found = next((folder / filename for folder in search_dirs
                      if (folder / filename).is_file()), None)
        if found is None:
            missing.append(filename)
        else:
            logger.info("Source file found: %s", found)

    if missing:
        raise FileNotFoundError(
            "Required source CSV files were not found in data/raw or data/: "
            + ", ".join(missing)
        )


def run_pipeline() -> int:
    configure_logging()
    create_output_directories()

    logger.info("=" * 65)
    logger.info("EXECUTIVE KPI PIPELINE STARTED")
    logger.info("=" * 65)

    logger.info("STEP 1: Checking source data.")
    check_source_files()

    logger.info("STEP 2: Running transaction ingestion.")
    ingestion_result = run_ingestion(project_root=config.BASE_DIR)

    cleaned_file = Path(config.CLEANED_DATA_FILE)
    quarantine_file = Path(config.QUARANTINE_FILE)

    if not cleaned_file.is_file():
        raise FileNotFoundError(f"Cleaned transaction file not created: {cleaned_file}")
    if not quarantine_file.is_file():
        raise FileNotFoundError(f"Quarantine file not created: {quarantine_file}")

    logger.info("Cleaned data: %s", cleaned_file)
    logger.info("Quarantine data: %s", quarantine_file)
    if hasattr(ingestion_result, "summary"):
        logger.info("Ingestion summary: %s", ingestion_result.summary)

    logger.info("STEP 3: Loading transactions into MySQL.")
    load_result = load_transactions_to_database(
        csv_path=cleaned_file,
        project_root=config.BASE_DIR,
    )

    load_status = str(load_result.status).lower()
    logger.info("Database status: %s", load_status)

    if load_status == "failed":
        raise RuntimeError(f"Database loading failed: {load_result.error}")
    if load_status not in {"success", "skipped"}:
        raise RuntimeError(f"Unexpected database status: {load_result.status}")

    logger.info("Records inserted in this run: %s", load_result.records_inserted)

    # The source CSV is authoritative for classification fields. Synchronise
    # existing rows by source lineage before rebuilding/upserting fact_actuals.
    # This is UPDATE-only: transaction IDs and all other source/financial fields
    # in fact_transactions are preserved.
    logger.info("STEP 3B: Synchronising existing transaction classifications.")
    classification_result = synchronize_transaction_classifications(
        csv_path=cleaned_file,
        project_root=config.BASE_DIR,
    )
    logger.info("Classification synchronisation: %s", classification_result)

    # Run even when the transaction loader reports "skipped": reporting
    # tables may be empty or incomplete from an earlier pipeline execution.
    logger.info("STEP 4: Populating reporting dimensions and fact_actuals.")
    reporting_result = populate_reporting_tables(project_root=config.BASE_DIR)
    logger.info("Reporting-table reconciliation: %s", reporting_result)

    logger.info("STEP 5: Calculating KPIs.")
    kpi_results = calculate_all_kpis(processed_data_path=cleaned_file)
    if not isinstance(kpi_results, Mapping):
        raise TypeError("KPI calculation did not return a mapping.")

    logger.info("STEP 6: Saving KPI results.")
    kpi_output = save_kpi_results(kpi_results, config.KPI_OUTPUT_FILE)
    logger.info("KPI results saved: %s", kpi_output)

    logger.info("STEP 7: Generating executive commentary.")

    # Generate Power BI only after MySQL reporting tables have been populated
    # and reconciled. The scaffold writes the PBIP semantic model and report
    # files; it does not execute a separate ETL or reload the database.
    logger.info("STEP 8: Generating the Power BI Project (PBIP).")
    pbip_result = run_scaffold_pbip()
    logger.info("PBIP generation completed: %s", pbip_result.get("pbip_file"))
    logger.info(
        "Power BI assets: pages=%s, visuals=%s, model_tables=%s",
        len(pbip_result.get("pages_created", [])),
        pbip_result.get("visual_count"),
        pbip_result.get("table_count"),
    )

    logger.info("=" * 65)
    logger.info("PIPELINE COMPLETED SUCCESSFULLY")
    logger.info("=" * 65)
    logger.info("OUTPUT FILES:")
    logger.info("1. %s", cleaned_file)
    logger.info("2. %s", kpi_output)
    logger.info("3. %s", quarantine_file)
    logger.info("4. %s", pbip_result["pbip_file"])
    return 0


def main() -> None:
    try:
        exit_code = run_pipeline()
    except Exception:
        logger.exception("EXECUTIVE KPI PIPELINE FAILED")
        raise SystemExit(1)
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
