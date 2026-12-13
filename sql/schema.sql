-- ============================================================
-- Automated Executive KPI & Board Reporting Engine
-- MySQL 8.0+
-- Database: exec_board_reporting
--
-- IMPORTANT:
-- This is the SAFE schema file read by the Python ETL.
-- Do NOT put DROP DATABASE in this file: the ETL executes it.
-- The one-time destructive reset is in reset_database.sql.
--
-- fact_transactions is the ETL load target.
-- Reporting dimensions/fact are populated AFTER the ETL by
-- populate_reporting.sql.
-- fact_budget_opex is retained for compatibility but is not
-- populated with synthetic values.
-- ============================================================

CREATE DATABASE IF NOT EXISTS exec_board_reporting
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE exec_board_reporting;

-- 1. SOURCE TRANSACTIONS: exact column contract for current ETL
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    source_file VARCHAR(255) NOT NULL,
    source_row_number BIGINT NOT NULL,
    invoice_no VARCHAR(50) NOT NULL,
    stock_code VARCHAR(50) NOT NULL,
    description TEXT,
    quantity INT NOT NULL,
    invoice_date DATETIME NOT NULL,
    unit_price DECIMAL(15,4) NOT NULL,
    customer_id VARCHAR(50) DEFAULT NULL,
    country VARCHAR(100) DEFAULT NULL,
    transaction_value DECIMAL(18,4) NOT NULL,
    transaction_type VARCHAR(30) NOT NULL,
    is_cancelled TINYINT(1) NOT NULL DEFAULT 0,
    is_return TINYINT(1) NOT NULL DEFAULT 0,
    is_sale TINYINT(1) NOT NULL DEFAULT 0,
    return_value DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
    gross_sales_value DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
    `year_month` CHAR(7) NOT NULL,
    `year` SMALLINT NOT NULL,
    `month` TINYINT NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    is_non_product_code TINYINT(1) NOT NULL DEFAULT 0,
    is_zero_price TINYINT(1) NOT NULL DEFAULT 0,
    is_missing_customer_id TINYINT(1) NOT NULL DEFAULT 0,
    is_missing_description TINYINT(1) NOT NULL DEFAULT 0,
    is_missing_country TINYINT(1) NOT NULL DEFAULT 0,
    is_potential_duplicate TINYINT(1) NOT NULL DEFAULT 0,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (transaction_id),
    UNIQUE KEY uq_transaction_source (source_file, source_row_number),
    KEY idx_invoice_no (invoice_no),
    KEY idx_invoice_date (invoice_date),
    KEY idx_customer_id (customer_id),
    KEY idx_country (country),
    KEY idx_year_month (`year_month`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. DATE DIMENSION
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INT NOT NULL,
    full_date DATE NOT NULL,
    calendar_year SMALLINT NOT NULL,
    calendar_quarter TINYINT NOT NULL,
    calendar_month TINYINT NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    day_of_month TINYINT NOT NULL,
    day_name VARCHAR(20) NOT NULL,
    day_of_week TINYINT NOT NULL,
    is_weekend TINYINT(1) NOT NULL DEFAULT 0,
    PRIMARY KEY (date_key),
    UNIQUE KEY uq_dim_date_full_date (full_date),
    KEY idx_dim_date_year_month (calendar_year, calendar_month)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. GEOGRAPHY DIMENSION
CREATE TABLE IF NOT EXISTS dim_geography (
    geography_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    country VARCHAR(100) NOT NULL,
    region VARCHAR(100) DEFAULT NULL,
    continent VARCHAR(100) DEFAULT NULL,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (geography_key),
    UNIQUE KEY uq_dim_geography_country (country)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. CUSTOMER COHORT DIMENSION
CREATE TABLE IF NOT EXISTS dim_customer_cohort (
    customer_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    customer_id VARCHAR(50) NOT NULL,
    cohort_date_key INT DEFAULT NULL,
    cohort_year SMALLINT DEFAULT NULL,
    cohort_month TINYINT DEFAULT NULL,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (customer_key),
    UNIQUE KEY uq_dim_customer_id (customer_id),
    KEY idx_customer_cohort_period (cohort_year, cohort_month),
    KEY idx_customer_cohort_date (cohort_date_key),
    CONSTRAINT fk_customer_cohort_date
        FOREIGN KEY (cohort_date_key) REFERENCES dim_date(date_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. TRANSACTIONAL REPORTING FACT
-- One row per source transaction; transaction_id is shared with source fact.
CREATE TABLE IF NOT EXISTS fact_actuals (
    transaction_id BIGINT UNSIGNED NOT NULL,
    date_key INT NOT NULL,
    geography_key BIGINT UNSIGNED DEFAULT NULL,
    customer_key BIGINT UNSIGNED DEFAULT NULL,
    invoice_no VARCHAR(50) NOT NULL,
    stock_code VARCHAR(50) DEFAULT NULL,
    quantity INT NOT NULL DEFAULT 0,
    gross_sales_value DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
    return_value DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
    net_revenue DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
    transaction_type VARCHAR(30) DEFAULT NULL,
    is_cancelled TINYINT(1) NOT NULL DEFAULT 0,
    is_return TINYINT(1) NOT NULL DEFAULT 0,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (transaction_id),
    KEY idx_actuals_date (date_key),
    KEY idx_actuals_geography (geography_key),
    KEY idx_actuals_customer (customer_key),
    KEY idx_actuals_invoice (invoice_no),
    CONSTRAINT fk_actuals_transaction
        FOREIGN KEY (transaction_id) REFERENCES fact_transactions(transaction_id),
    CONSTRAINT fk_actuals_date
        FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
    CONSTRAINT fk_actuals_geography
        FOREIGN KEY (geography_key) REFERENCES dim_geography(geography_key),
    CONSTRAINT fk_actuals_customer
        FOREIGN KEY (customer_key) REFERENCES dim_customer_cohort(customer_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 6. BUDGET/OPEx STRUCTURE
-- Intentionally empty unless genuine budget source data is supplied.
CREATE TABLE IF NOT EXISTS fact_budget_opex (
    budget_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    date_key INT NOT NULL,
    geography_key BIGINT UNSIGNED DEFAULT NULL,
    budget_category VARCHAR(100) NOT NULL,
    budget_amount DECIMAL(18,4) NOT NULL,
    currency_code CHAR(3) NOT NULL DEFAULT 'GBP',
    source_file VARCHAR(255) DEFAULT NULL,
    created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (budget_id),
    KEY idx_budget_date (date_key),
    KEY idx_budget_geography (geography_key),
    KEY idx_budget_category (budget_category),
    CONSTRAINT fk_budget_date
        FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
    CONSTRAINT fk_budget_geography
        FOREIGN KEY (geography_key) REFERENCES dim_geography(geography_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;


-- 7. EXECUTIVE SCORECARD
-- Cancelled credit notes reduce net revenue, but are excluded
-- from gross sales, returns, orders, customers and quantity.
-- Budget remains NULL until genuine budget data is supplied.

CREATE OR REPLACE VIEW vw_executive_scorecard AS
SELECT
    COALESCE(a.gross_sales, 0) AS gross_sales,
    COALESCE(a.total_returns, 0) AS total_returns,
    COALESCE(a.net_revenue, 0) AS net_revenue,
    COALESCE(a.total_orders, 0) AS total_orders,
    COALESCE(a.total_customers, 0) AS total_customers,
    COALESCE(a.total_quantity, 0) AS total_quantity,

    CASE
        WHEN COALESCE(a.total_orders, 0) > 0
        THEN a.net_revenue / a.total_orders
        ELSE 0
    END AS average_order_value,

    CASE
        WHEN COALESCE(a.gross_sales, 0) > 0
        THEN a.total_returns / a.gross_sales * 100
        ELSE 0
    END AS return_rate_percentage,

    b.total_budget AS total_budget

FROM
(
    SELECT
        SUM(
            CASE WHEN is_cancelled = 0
                 THEN gross_sales_value ELSE 0 END
        ) AS gross_sales,

        SUM(
            CASE WHEN is_cancelled = 0
                 THEN return_value ELSE 0 END
        ) AS total_returns,

        -- Include cancelled credit-note deductions.
        SUM(net_revenue) AS net_revenue,

        COUNT(
            DISTINCT CASE WHEN is_cancelled = 0
                          THEN invoice_no END
        ) AS total_orders,

        COUNT(
            DISTINCT CASE WHEN is_cancelled = 0
                          THEN customer_key END
        ) AS total_customers,

        SUM(
            CASE WHEN is_cancelled = 0
                 THEN quantity ELSE 0 END
        ) AS total_quantity

    FROM fact_actuals
) AS a

CROSS JOIN
(
    SELECT SUM(budget_amount) AS total_budget
    FROM fact_budget_opex
) AS b;


-- 8. MONTHLY AND COUNTRY SUMMARY
-- Keep cancelled credit notes in net revenue only.
-- Other cancelled transaction metrics remain excluded.

CREATE OR REPLACE VIEW vw_monthly_domain_summary AS
SELECT
    d.calendar_year AS reporting_year,
    d.calendar_month AS reporting_month_number,
    d.month_name AS reporting_month,

    CONCAT(
        d.calendar_year, '-',
        LPAD(d.calendar_month, 2, '0')
    ) AS reporting_period,

    COALESCE(g.country, 'Unspecified') AS country,

    SUM(
        CASE WHEN fa.is_cancelled = 0
             THEN fa.gross_sales_value ELSE 0 END
    ) AS gross_sales,

    SUM(
        CASE WHEN fa.is_cancelled = 0
             THEN fa.return_value ELSE 0 END
    ) AS total_returns,

    -- Include cancelled credit-note deductions.
    SUM(fa.net_revenue) AS net_revenue,

    COUNT(
        DISTINCT CASE WHEN fa.is_cancelled = 0
                      THEN fa.invoice_no END
    ) AS total_orders,

    COUNT(
        DISTINCT CASE WHEN fa.is_cancelled = 0
                      THEN fa.customer_key END
    ) AS total_customers,

    SUM(
        CASE WHEN fa.is_cancelled = 0
             THEN fa.quantity ELSE 0 END
    ) AS total_quantity

FROM fact_actuals AS fa

INNER JOIN dim_date AS d
    ON fa.date_key = d.date_key

LEFT JOIN dim_geography AS g
    ON fa.geography_key = g.geography_key

GROUP BY
    d.calendar_year,
    d.calendar_month,
    d.month_name,
    g.country;
