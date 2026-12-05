"""
config.py

Central configuration module for the
Automated Executive KPI & Board Reporting Engine.

Responsibilities:
- Manage project directories and file paths.
- Load environment variables.
- Provide MySQL database configuration.
- Define processing and logging settings.
"""

import os
from pathlib import Path

from dotenv import load_dotenv


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

# Automatically identify the project root directory.
BASE_DIR = Path(__file__).resolve().parent

PROJECT_NAME = "Automated Executive KPI & Board Reporting Engine"


# ============================================================
# 2. DATA DIRECTORIES
# ============================================================

DATA_DIR = BASE_DIR / "data"

RAW_DATA_DIR = DATA_DIR / "raw"

PROCESSED_DATA_DIR = DATA_DIR / "processed"

QUARANTINE_DIR = DATA_DIR / "quarantine"


# Source CSV files
RAW_FILE_1 = RAW_DATA_DIR / "online_retail_II_2009_2010.csv"

RAW_FILE_2 = RAW_DATA_DIR / "online_retail_II_2010_2011.csv"


# Processed data files
CLEANED_DATA_FILE = PROCESSED_DATA_DIR / "cleaned_transactions.csv"

VALIDATED_DATA_FILE = PROCESSED_DATA_DIR / "validated_transactions.csv"

KPI_OUTPUT_FILE = PROCESSED_DATA_DIR / "kpi_results.csv"

QUARANTINE_FILE = QUARANTINE_DIR / "quarantine_rows.csv"


# ============================================================
# 3. LOGGING CONFIGURATION
# ============================================================

LOG_DIR = BASE_DIR / "logs"

LOG_FILE = LOG_DIR / "ingestion.log"

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()


# ============================================================
# 4. REPORT & PBIP CONFIGURATION
# ============================================================

REPORT_DIR = BASE_DIR / "reports"

REPORT_FILENAME = "executive_kpi_report.pdf"

REPORT_FILE = REPORT_DIR / REPORT_FILENAME

PBIP_DIR = Path(os.getenv("PBIP_DIR", str(BASE_DIR / "pbip")))

PBIP_PROJECT_NAME = os.getenv(
    "PBIP_PROJECT_NAME",
    "automated_executive_kpi___board_reporting_engine",
)


# ============================================================
# 5. DATABASE CONFIGURATION
# ============================================================

# Load environment variables from the project root .env file.
load_dotenv(BASE_DIR / ".env")

DB_HOST = os.getenv("DB_HOST", "localhost")

DB_PORT = int(os.getenv("DB_PORT", "3306"))

DB_NAME = os.getenv("DB_NAME", "exec_board_reporting")

DB_USER = os.getenv("DB_USER", "root")

DB_PASSWORD = os.getenv("DB_PASSWORD", "arjun123")


# ============================================================
# 6. DATA PROCESSING CONFIGURATION
# ============================================================

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10000"))

CSV_ENCODING = "utf-8-sig"

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

CURRENCY = "GBP"

CURRENCY_SYMBOL = "£"


# ============================================================
# 7. CREATE REQUIRED DIRECTORIES
# ============================================================

REQUIRED_DIRECTORIES = [
    RAW_DATA_DIR,
    PROCESSED_DATA_DIR,
    QUARANTINE_DIR,
    LOG_DIR,
    REPORT_DIR,
    PBIP_DIR,
]


def create_project_directories():
    """
    Create required project directories if they do not exist.
    """
    for directory in REQUIRED_DIRECTORIES:
        directory.mkdir(parents=True, exist_ok=True)


# ============================================================
# 8. CONFIGURATION VALIDATION
# ============================================================

def validate_database_config():
    """
    Check that the required database settings are available.

    Raises:
        ValueError: If required database settings are missing.
    """
    required_settings = {
        "DB_HOST": DB_HOST,
        "DB_NAME": DB_NAME,
        "DB_USER": DB_USER,
        "DB_PASSWORD": DB_PASSWORD,
    }

    missing_settings = [
        name
        for name, value in required_settings.items()
        if not value
    ]

    if missing_settings:
        raise ValueError(
            "Missing database configuration: "
            + ", ".join(missing_settings)
        )

    if not 1 <= DB_PORT <= 65535:
        raise ValueError("DB_PORT must be between 1 and 65535.")


def validate_project_config():
    """
    Validate essential project configuration.
    """
    if not BASE_DIR.exists():
        raise FileNotFoundError(
            f"Project directory does not exist: {BASE_DIR}"
        )

    if BATCH_SIZE <= 0:
        raise ValueError("BATCH_SIZE must be greater than zero.")

    if LOG_LEVEL not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ValueError(f"Invalid LOG_LEVEL: {LOG_LEVEL}")


# ============================================================
# 9. INITIALISE PROJECT DIRECTORIES
# ============================================================

create_project_directories()
validate_project_config()