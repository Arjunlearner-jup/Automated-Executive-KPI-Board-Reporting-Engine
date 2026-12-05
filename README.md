# Automated Executive KPI & Board Reporting Engine

An end-to-end Python and MySQL reporting pipeline that processes Online Retail II transaction data, calculates executive KPIs, generates board-ready commentary and reports, loads transaction data into MySQL, and scaffolds a Power BI PBIP project.

## Project Purpose

The project converts retail transaction records into executive-level measures covering:

- Net revenue and gross sales
- Revenue growth and monthly revenue
- Orders and average order value
- Customers and repeat-purchase behavior
- Customer lifetime revenue
- Return rates
- Revenue by country
- Top products
- Revenue reconciliation

## Project Structure

```text
main.py                         Pipeline orchestrator
config.py                       Paths and database configuration
src/
  ingest.py                     Extraction, validation, transformation, and quarantine
  kpi_analytics.py              Executive KPI calculations
  kpi_commentary.py             Deterministic executive commentary generation
  executive_summary.py          Board report Markdown and JSON generation
  database_loader.py            Batched MySQL fact-table loading
  scaffold_pbip.py              Power BI PBIP project generation
data/
  online_retail_II_2009_2010.csv
  online_retail_II_2010_2011.csv
  processed/                    Cleaned transactions and KPI outputs
  quarantine/                   Rejected source records
logs/                           Pipeline logs
reports/                        Generated executive reports
pbip/                           Generated Power BI project
```

## Requirements

- Python 3.10 or later
- MySQL 8.0 or later
- Power BI Desktop for opening the PBIP project

Install the Python dependencies:

```powershell
python -m pip install pandas numpy python-dotenv SQLAlchemy PyMySQL
```

The database loader uses `mysql-connector-python`. Install it explicitly if MySQL loading is required:

```powershell
python -m pip install mysql-connector-python
```

## Configuration

Database and project settings are managed in `config.py`. Connection values can also be supplied through environment variables or a project-root `.env` file.

| Variable | Default | Purpose |
|---|---|---|
| `DB_HOST` | `localhost` | MySQL host |
| `DB_PORT` | `3306` | MySQL port |
| `DB_NAME` | `exec_board_reporting` | Database name |
| `DB_USER` | `root` | Database user |
| `DB_PASSWORD` | None | Database password |
| `DB_BATCH_SIZE` | `5000` | Loader batch size |
| `DB_ON_EXISTING` | `skip` | Existing-file load behavior |
| `PBIP_DIR` | `pbip` | PBIP output directory |
| `PBIP_PROJECT_NAME` | `automated_executive_kpi___board_reporting_engine` | PBIP project name |

PowerShell example:

```powershell
$env:DB_HOST = "localhost"
$env:DB_PORT = "3306"
$env:DB_NAME = "exec_board_reporting"
$env:DB_USER = "root"
$env:DB_PASSWORD = "your-local-password"
$env:DB_BATCH_SIZE = "10000"
$env:DB_ON_EXISTING = "skip"
```

Do not commit real database passwords.

## Input Data

Place the source CSV files in `data/` or `data/raw/`:

- `online_retail_II_2009_2010.csv`
- `online_retail_II_2010_2011.csv`

The ingestion module accepts common variations of the source column names and writes traceability fields for every record:

- `source_file`
- `source_row_number`

## Pipeline Stages

### 1. Ingestion

`src/ingest.py`:

- Locates and reads both source CSV files
- Normalizes column names
- Converts quantities, prices, and invoice dates
- Validates required fields and business rules
- Separates valid and quarantined records
- Derives transaction values and sale, return, and cancellation classifications
- Writes `data/processed/cleaned_transactions.csv`
- Writes `data/quarantine/quarantine_rows.csv`
- Writes `logs/ingestion.log`

Run it standalone:

```powershell
python src/ingest.py
```

### 2. KPI Analytics

`src/kpi_analytics.py` calculates 13 executive KPIs from cleaned transactions and saves their report-ready representation to `data/processed/kpi_results.csv`.

Run it standalone:

```powershell
python src/kpi_analytics.py
```

The module reconciles gross sales against net revenue, including cancellations and confirmed customer returns.

### 3. Executive Commentary

`src/kpi_commentary.py` reads the KPI results and creates deterministic commentary covering:

- Revenue
- Sales and order volume
- Customers
- Products
- Geography
- Returns
- Risks and opportunities
- Recommended management actions

Run it standalone:

```powershell
python src/kpi_commentary.py
```

Output:

```text
data/processed/executive_commentary.json
```

### 4. Board Report

`src/executive_summary.py` combines KPI values, commentary, and data-quality audit information into Markdown and JSON reports.

Run it standalone:

```powershell
python src/executive_summary.py
```

Outputs:

```text
reports/executive_board_report.md
reports/executive_board_report.json
```

### 5. MySQL Loading

`src/database_loader.py` loads cleaned transactions into the `fact_transactions` table.




The loader:

- Uses the live MySQL table definition
- Matches CSV columns to table columns dynamically
- Skips CSV columns that do not exist in the table
- Uses source-file lineage and source-row numbers to prevent duplicate loads
- Supports `skip`, `fail`, and `replace` behavior for existing source files
- Uses a named MySQL lock
- Inserts data in batches
- Runs the insert and reconciliation inside one transaction

Run it standalone:

```powershell
python src/database_loader.py
```

CLI options:

```powershell
python src/database_loader.py --on-existing skip
python src/database_loader.py --on-existing fail
python src/database_loader.py --on-existing replace
python src/database_loader.py --batch-size 10000
python src/database_loader.py --csv data/processed/cleaned_transactions.csv
```

### 6. Power BI PBIP

`src/scaffold_pbip.py` creates a Power BI project under `pbip/` with MySQL-connected semantic-model tables, measures, relationships, and three report pages.

Run it standalone:

```powershell
python src/scaffold_pbip.py
```

Open the generated `.pbip` file in Power BI Desktop and refresh the model after configuring access to MySQL.

## Pipeline Orchestration

Run the configured orchestration entry point:

```powershell
python main.py
```

The `main.py` module loads stage adapters from `config.PIPELINE_ADAPTERS`. These adapters must return `main.StageResult` objects for ingestion, validation, and database loading. KPI, commentary, and report stages use the verified project modules.


## Important Data Rules

- Cancelled invoices are excluded from gross sales.
- Cancelled invoices with negative quantity are treated as credit notes and reduce net revenue.
- Negative quantity alone does not prove a customer return.
- Confirmed returns require an explicit upstream return classification, non-zero value, and identified customer.
- Known operational adjustment descriptions are not treated as customer returns.
- Return rate is reported as unavailable when original-order linkage is missing.
- Customer-specific KPIs exclude unidentified Customer IDs.
- The latest incomplete month is excluded from month-on-month revenue growth.
- Non-product codes are excluded from the top-products ranking.

## Generated Outputs

```text
data/processed/cleaned_transactions.csv
data/quarantine/quarantine_rows.csv
data/processed/kpi_results.csv
data/processed/executive_commentary.json
reports/executive_board_report.md
reports/executive_board_report.json
logs/ingestion.log
pbip/automated_executive_kpi___board_reporting_engine.pbip
```
