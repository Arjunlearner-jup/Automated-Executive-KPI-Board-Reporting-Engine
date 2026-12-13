"""
database_loader.py - Load validated transactions into MySQL (``fact_transactions``).

Scope
-----
Database loading ONLY: connect, read ``data/processed/cleaned_transactions.csv``,
insert into ``fact_transactions`` in batches, prevent duplicate loads, manage
the transaction and report a structured summary. No cleaning, validation,
classification, calculation or KPI logic lives here.

Schema handling (important)
---------------------------
``sql/schema.sql`` is not read or parsed. Instead, the module asks MySQL which
columns ``fact_transactions`` really has (``INFORMATION_SCHEMA.COLUMNS``) and
inserts the CSV columns whose names match table columns. Consequently:

* no column names are hard-coded or invented here;
* CSV columns that are not in the table are logged and skipped;
* a NOT NULL, no-default, non-generated table column that the CSV cannot supply
  stops the load before anything is written;
* ``source_file`` and ``source_row_number`` must exist in both the CSV and the
  table - they are the lineage key used to prevent duplicate loads.

Duplicate-load prevention
-------------------------
Lineage = (``source_file``, ``source_row_number``). Before loading, the module
counts existing rows per ``source_file`` in the table and applies ``on_existing``:

* ``"skip"``    (default) already fully loaded -> nothing is written, status
  ``"skipped"``; partially present data raises an error.
* ``"fail"``    any existing rows for these source files -> error.
* ``"replace"`` existing rows for these source files are deleted and re-inserted
  in the SAME transaction (all-or-nothing).

Plain ``INSERT`` is always used (never ``INSERT IGNORE``), so a unique-key
violation is raised, not hidden. A MySQL named lock prevents two loaders from
running at once. The whole load is a single transaction: it is committed only
after the post-insert row-count reconciliation passes, otherwise rolled back.

Configuration (assumed interface - adapt ``load_database_settings`` if yours differs)
-----------------------------------------------------------------------------------
Precedence: environment variables (``.env`` is loaded if python-dotenv is
installed) > ``config.py`` > defaults.

========================  ======================================================
Setting                   Source
========================  ======================================================
host (default localhost)  env ``DB_HOST``; ``config.DB_CONFIG["host"]`` / ``config.DB_HOST``
port (default 3306)       env ``DB_PORT``; ``config.DB_CONFIG["port"]`` / ``config.DB_PORT``
database                  env ``DB_NAME``; ``config.DB_CONFIG["database"]`` / ``config.DB_NAME``
user                      env ``DB_USER``; ``config.DB_CONFIG["user"]`` / ``config.DB_USER``
password                  env DB_PASSWORD; config.DB_PASSWORD
batch size (default 5000) env ``DB_BATCH_SIZE``; ``config.DB_BATCH_SIZE``
on_existing (``skip``)    env ``DB_ON_EXISTING``; ``config.DB_ON_EXISTING``
input CSV                 ``config.PROCESSED_DATA_PATH`` / ``config.CLEANED_TRANSACTIONS_PATH``
========================  ======================================================

Usage from ``main.py``::

    import database_loader
    summary = database_loader.load_transactions_to_database()
    if summary.status not in ("success", "skipped"):
        raise SystemExit(summary.error)
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Optional, Sequence

import pandas as pd

__all__ = [
    "DatabaseLoaderError",
    "ConfigurationError",
    "DatabaseSettings",
    "LoadSummary",
    "get_database_connection",
    "load_processed_data",
    "prepare_records_for_insertion",
    "insert_data_in_batches",
    "load_transactions_to_database",
    "synchronize_transaction_classifications",
    "main",
]

LOGGER = logging.getLogger("database_loader")

TARGET_TABLE = "fact_transactions"
DEFAULT_CSV = Path("data") / "processed" / "cleaned_transactions.csv"
LOG_PATH = Path("logs") / "ingestion.log"      # only used when run standalone
DEFAULT_BATCH_SIZE = 5_000
DEFAULT_ON_EXISTING = "skip"
VALID_ON_EXISTING = ("skip", "fail", "replace")
LINEAGE_COLUMNS = ("source_file", "source_row_number")

# How the CSV written by ingest.py is parsed (type handling only - no cleaning).
# Any CSV column not listed here is read as text.
_STRING_COLUMNS = (
    "invoice_no", "stock_code", "description", "customer_id", "country",
    "source_file", "year_month", "month_name", "transaction_type",
    "invoice_date",  # passed through as 'YYYY-MM-DD HH:MM:SS' text; MySQL parses it
)
_INT_COLUMNS = ("quantity", "source_row_number", "year", "month")
_FLOAT_COLUMNS = ("unit_price", "transaction_value", "return_value", "gross_sales_value")
_BOOL_COLUMNS = (
    "is_sale", "is_return", "is_cancelled", "is_non_product_code", "is_zero_price",
    "is_missing_customer_id", "is_missing_description", "is_missing_country",
    "is_potential_duplicate",
)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")


# --------------------------------------------------------------------------- #
# Types
# --------------------------------------------------------------------------- #

class DatabaseLoaderError(RuntimeError):
    """Raised for loader failures (bad input, schema mismatch, DB errors...)."""


class ConfigurationError(DatabaseLoaderError):
    """Raised when required database configuration is missing or invalid."""


@dataclass(frozen=True)
class DatabaseSettings:
    """Connection settings. The password is never shown in ``repr`` / logs."""

    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)
    connect_timeout: int = 30

    def safe_description(self) -> str:
        """Human-readable target description without credentials."""
        return f"{self.user}@{self.host}:{self.port}/{self.database}"


@dataclass
class LoadSummary:
    """Structured result of a load run.

    ``status`` is ``"success"``, ``"skipped"`` (already loaded) or ``"failed"``.
    ``error`` is ``None`` or ``{"type": ..., "message": ...}``.
    """

    status: str = "failed"
    records_read: int = 0
    records_inserted: int = 0
    batches: int = 0
    duration_seconds: float = 0.0
    error: Optional[dict[str, str]] = None
    input_file: Optional[str] = None
    target_table: str = TARGET_TABLE
    on_existing: str = DEFAULT_ON_EXISTING
    source_files: dict[str, int] = field(default_factory=dict)
    rows_replaced: int = 0
    columns_loaded: list[str] = field(default_factory=list)
    columns_skipped: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return the summary as a plain dictionary."""
        return asdict(self)


# --------------------------------------------------------------------------- #
# Configuration helpers
# --------------------------------------------------------------------------- #

def find_project_root(explicit: Optional[Path | str] = None) -> Path:
    """Return the project root (explicit > RETAIL_PROJECT_ROOT > folder containing ``data``)."""
    if explicit:
        return Path(explicit).expanduser().resolve()
    env_root = os.environ.get("RETAIL_PROJECT_ROOT")
    if env_root:
        return Path(env_root).expanduser().resolve()
    here = Path(__file__).resolve().parent
    for candidate in (here, here.parent, Path.cwd()):
        if (candidate / "data").is_dir():
            return candidate
    return here


def _load_dotenv(project_root: Path) -> None:
    """Load ``<root>/.env`` into the environment if python-dotenv is available."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        LOGGER.debug("python-dotenv not installed; relying on process environment")
        return
    load_dotenv(project_root / ".env", override=False)


def _import_project_config(project_root: Path) -> Any:
    """Import the project's ``config`` module, or return ``None`` if absent."""
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))
    try:
        import config  # type: ignore[import-not-found]
        return config
    except ImportError:
        LOGGER.warning("config.py not found/importable; using environment variables only")
        return None


def _config_value(cfg: Any, key: str, *attr_names: str) -> Any:
    """Look a value up in ``cfg.DB_CONFIG[key]`` / ``cfg.DATABASE_CONFIG[key]`` or ``cfg.<ATTR>``."""
    if cfg is None:
        return None
    for dict_name in ("DB_CONFIG", "DATABASE_CONFIG"):
        mapping = getattr(cfg, dict_name, None)
        if isinstance(mapping, dict) and mapping.get(key) not in (None, ""):
            return mapping[key]
    for name in attr_names:
        value = getattr(cfg, name, None)
        if value not in (None, ""):
            return value
    return None


def load_database_settings(project_root: Path) -> tuple[DatabaseSettings, dict[str, Any]]:
    """Resolve connection settings and loader options.

    Returns:
        ``(settings, options)`` where options holds ``batch_size``,
        ``on_existing`` and ``csv_path``.

    Raises:
        ConfigurationError: if required values are missing or invalid.
    """
    _load_dotenv(project_root)
    cfg = _import_project_config(project_root)
    env = os.environ

    def pick(env_name: str, key: str, *attrs: str, default: Any = None) -> Any:
        value = env.get(env_name)
        if value not in (None, ""):
            return value
        value = _config_value(cfg, key, *attrs)
        return default if value is None else value

    host = pick("DB_HOST", "host", "DB_HOST", default="localhost")
    port = pick("DB_PORT", "port", "DB_PORT", default=3306)
    database = pick("DB_NAME", "database", "DB_NAME", "DB_DATABASE")
    user = pick("DB_USER", "user", "DB_USER")
    password = pick("DB_PASSWORD", "password", "DB_PASSWORD")

    missing = [n for n, v in (("DB_NAME", database), ("DB_USER", user)) if not v]
    if not password:
        missing.append("DB_PASSWORD")

    if missing:
        raise ConfigurationError(
            "Missing database configuration: " + ", ".join(missing)
            + ". Check config.py or your .env file."
        )
    try:
        port = int(port)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(f"DB_PORT must be an integer, got {port!r}") from exc

    batch_size = pick("DB_BATCH_SIZE", "batch_size", "DB_BATCH_SIZE", default=DEFAULT_BATCH_SIZE)
    on_existing = str(pick("DB_ON_EXISTING", "on_existing", "DB_ON_EXISTING",
                           default=DEFAULT_ON_EXISTING)).lower()
    csv_setting = _config_value(cfg, "processed_path", "PROCESSED_DATA_PATH",
                                "CLEANED_TRANSACTIONS_PATH")
    csv_path = Path(csv_setting) if csv_setting else DEFAULT_CSV
    if not csv_path.is_absolute():
        csv_path = project_root / csv_path

    settings = DatabaseSettings(host=str(host), port=port, database=str(database),
                                user=str(user), password=password)
    return settings, {"batch_size": _validate_batch_size(batch_size),
                      "on_existing": _validate_on_existing(on_existing),
                      "csv_path": csv_path}


def _validate_batch_size(value: Any) -> int:
    try:
        size = int(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(f"Batch size must be an integer, got {value!r}") from exc
    if size < 1:
        raise ConfigurationError("Batch size must be >= 1")
    return size


def _validate_on_existing(value: str) -> str:
    if value not in VALID_ON_EXISTING:
        raise ConfigurationError(f"on_existing must be one of {VALID_ON_EXISTING}, got {value!r}")
    return value


# --------------------------------------------------------------------------- #
# A. Connection
# --------------------------------------------------------------------------- #

def get_database_connection(settings: DatabaseSettings) -> Any:
    """Open a MySQL connection (autocommit off, utf8mb4).

    Uses ``mysql-connector-python``; it is imported lazily so this module can be
    imported (and tested) without the driver installed.

    Raises:
        DatabaseLoaderError: if the driver is missing or the connection fails.
    """
    try:
        import mysql.connector
    except ImportError as exc:
        raise DatabaseLoaderError(
            "mysql-connector-python is not installed (pip install mysql-connector-python)"
        ) from exc

    LOGGER.info("Connecting to MySQL: %s", settings.safe_description())
    try:
        connection = mysql.connector.connect(
            host=settings.host,
            port=settings.port,
            database=settings.database,
            user=settings.user,
            password=settings.password,
            charset="utf8mb4",
            autocommit=False,
            connection_timeout=settings.connect_timeout,
        )
    except mysql.connector.Error as exc:
        raise DatabaseLoaderError(
            f"Could not connect to MySQL at {settings.safe_description()}: {exc}"
        ) from exc
    LOGGER.info("Connected to MySQL: %s", settings.safe_description())
    return connection


# --------------------------------------------------------------------------- #
# B. Read processed data
# --------------------------------------------------------------------------- #

def _csv_read_options() -> dict[str, Any]:
    # Only empty fields become NULL; strings such as "NA" are real values.
    return dict(encoding="utf-8-sig", keep_default_na=False, na_values=[""])


def inspect_csv(csv_path: Path) -> tuple[list[str], dict[str, int], int]:
    """Cheaply scan the CSV for its header, rows per ``source_file`` and total rows.

    Only the ``source_file`` column is read in full, keeping memory low.

    Returns:
        ``(header_columns, rows_per_source_file, total_rows)``
    """
    if not csv_path.is_file():
        raise DatabaseLoaderError(f"Input file not found: {csv_path}")
    try:
        header = list(pd.read_csv(csv_path, nrows=0, **_csv_read_options()).columns)
        missing = [c for c in LINEAGE_COLUMNS if c not in header]
        if missing:
            raise DatabaseLoaderError(f"Input file lacks lineage column(s): {missing}")
        lineage = pd.read_csv(csv_path, usecols=["source_file"], dtype="category",
                              **_csv_read_options())["source_file"]
    except (pd.errors.ParserError, pd.errors.EmptyDataError, UnicodeDecodeError, OSError) as exc:
        raise DatabaseLoaderError(f"Cannot read {csv_path}: {exc}") from exc

    total = int(len(lineage))
    counts = {str(k): int(v) for k, v in lineage.value_counts(dropna=True).items() if v > 0}
    if total == 0:
        raise DatabaseLoaderError(f"{csv_path.name} contains no data rows")
    if sum(counts.values()) != total:
        raise DatabaseLoaderError("Some rows have an empty source_file; lineage is required")
    return header, counts, total


def load_processed_data(
    csv_path: Path,
    columns: Optional[Sequence[str]] = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> Iterator[pd.DataFrame]:
    """Stream the processed CSV as DataFrame chunks of at most ``batch_size`` rows.

    Column names are preserved exactly as written by ``ingest.py``. Parsing only
    assigns types (text / integer / float / boolean); empty fields become
    ``NA``. Values are not cleaned or altered.

    Args:
        csv_path: Path to ``cleaned_transactions.csv``.
        columns: Subset of columns to read (default: all).
        batch_size: Rows per chunk.
    """
    dtypes: defaultdict[str, Any] = defaultdict(lambda: str)
    dtypes.update({c: str for c in _STRING_COLUMNS})
    dtypes.update({c: "Int64" for c in _INT_COLUMNS})
    dtypes.update({c: "float64" for c in _FLOAT_COLUMNS})
    dtypes.update({c: "boolean" for c in _BOOL_COLUMNS})
    try:
        yield from pd.read_csv(
            csv_path,
            usecols=list(columns) if columns else None,
            dtype=dtypes,
            chunksize=batch_size,
            **_csv_read_options(),
        )
    except (pd.errors.ParserError, ValueError, OSError) as exc:
        raise DatabaseLoaderError(f"Failed while reading {csv_path}: {exc}") from exc


def prepare_records_for_insertion(
    chunk: pd.DataFrame,
    columns: Optional[Sequence[str]] = None,
) -> list[tuple[Any, ...]]:
    """Convert a DataFrame chunk to a list of parameter tuples.

    ``NaN`` / ``NaT`` / ``pd.NA`` become ``None`` (SQL ``NULL``) and numpy /
    pandas scalars become plain Python ``int`` / ``float`` / ``bool`` / ``str``.
    Values are otherwise passed through unchanged.
    """
    cols = list(columns) if columns is not None else list(chunk.columns)
    column_values = []
    for col in cols:
        series = chunk[col]
        column_values.append(series.astype(object).where(series.notna(), None).tolist())
    return list(zip(*column_values))


# --------------------------------------------------------------------------- #
# Schema discovery / duplicate-load checks
# --------------------------------------------------------------------------- #

def _quote(identifier: str) -> str:
    """Backtick-quote a MySQL identifier."""
    return "`" + identifier.replace("`", "``") + "`"


def _as_str(value: Any) -> str:
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


def _resolve_insert_columns(cursor: Any, csv_columns: Sequence[str]) -> tuple[list[str], list[str]]:
    """Match CSV columns against the live table definition.

    Returns:
        ``(columns_to_insert, csv_columns_not_in_table)``

    Raises:
        DatabaseLoaderError: if the table is missing, lineage columns are not in
            the table, or a required table column cannot be supplied by the CSV.
    """
    cursor.execute(
        "SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA "
        "FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
        (TARGET_TABLE,),
    )
    rows = cursor.fetchall()
    if not rows:
        raise DatabaseLoaderError(
            f"Table {TARGET_TABLE!r} not found in the current database; apply sql/schema.sql first"
        )

    loadable: list[str] = []
    required_unsupplied: list[str] = []
    table_columns: set[str] = set()
    for name, nullable, default, extra in rows:
        name, extra = _as_str(name), _as_str(extra).lower()
        table_columns.add(name)
        if "auto_increment" in extra or "generated" in extra:
            continue
        loadable.append(name)
        if _as_str(nullable).upper() == "NO" and default is None:
            required_unsupplied.append(name)

    insert_columns = [c for c in csv_columns if c in loadable]
    skipped = [c for c in csv_columns if c not in loadable]

    missing_lineage = [c for c in LINEAGE_COLUMNS if c not in insert_columns]
    if missing_lineage:
        raise DatabaseLoaderError(
            f"{TARGET_TABLE} cannot be loaded safely: lineage column(s) {missing_lineage} "
            "are missing from the table or the CSV"
        )
    unsupplied = [c for c in required_unsupplied if c not in insert_columns]
    if unsupplied:
        raise DatabaseLoaderError(
            f"{TARGET_TABLE} has required column(s) the CSV does not provide: {unsupplied}"
        )
    return insert_columns, skipped


def _count_existing_rows(cursor: Any, source_files: Sequence[str]) -> dict[str, int]:
    """Return ``{source_file: rows already in the table}`` for the given files."""
    placeholders = ", ".join(["%s"] * len(source_files))
    cursor.execute(
        f"SELECT `source_file`, COUNT(*) FROM {_quote(TARGET_TABLE)} "
        f"WHERE `source_file` IN ({placeholders}) GROUP BY `source_file`",
        tuple(source_files),
    )
    return {_as_str(name): int(count) for name, count in cursor.fetchall()}


def _count_rows_for_files(cursor: Any, source_files: Sequence[str]) -> int:
    placeholders = ", ".join(["%s"] * len(source_files))
    cursor.execute(
        f"SELECT COUNT(*) FROM {_quote(TARGET_TABLE)} WHERE `source_file` IN ({placeholders})",
        tuple(source_files),
    )
    return int(cursor.fetchone()[0])


# --------------------------------------------------------------------------- #
# D. Batch insertion
# --------------------------------------------------------------------------- #

def insert_data_in_batches(
    cursor: Any,
    columns: Sequence[str],
    batches: Iterable[list[tuple[Any, ...]]],
    total_rows: Optional[int] = None,
) -> tuple[int, int, int]:
    """Insert prepared record batches with one parameterised ``executemany`` each.

    This function does NOT commit or roll back; the caller owns the transaction.
    Any database error propagates (nothing is swallowed).

    Args:
        cursor: Open DB-API cursor.
        columns: Target column names, in the same order as the tuple values.
        batches: Iterable yielding lists of parameter tuples.
        total_rows: Expected total (used only for progress logging).

    Returns:
        ``(records_read, records_inserted, batch_count)``
    """
    sql = (
        f"INSERT INTO {_quote(TARGET_TABLE)} ({', '.join(_quote(c) for c in columns)}) "
        f"VALUES ({', '.join(['%s'] * len(columns))})"
    )
    read = inserted = batch_count = 0
    for records in batches:
        if not records:
            continue
        batch_count += 1
        read += len(records)
        cursor.executemany(sql, records)
        affected = cursor.rowcount
        if affected is not None and affected >= 0 and affected != len(records):
            LOGGER.warning("Batch %d: driver reported %d affected rows for %d records",
                           batch_count, affected, len(records))
        inserted += len(records) if affected in (None, -1) else affected
        LOGGER.info("Batch %d: %s records inserted (cumulative %s%s)",
                    batch_count, f"{len(records):,}", f"{inserted:,}",
                    f" of {total_rows:,}" if total_rows else "")
    return read, inserted, batch_count


def initialize_database(settings, project_root):
    """
    Initialise the MySQL database using sql/schema.sql.

    1. Connect to MySQL without selecting a database.
    2. Read sql/schema.sql.
    3. Create the database.
    4. Select the database.
    5. Create the transaction table.
    6. Verify that fact_transactions exists.
    """

    import re
    import mysql.connector

    connection = None
    cursor = None

    project_root = Path(project_root).resolve()
    schema_path = project_root / "sql" / "schema.sql"

    try:
        # --------------------------------------------------
        # 1. Check schema file
        # --------------------------------------------------

        if not schema_path.is_file():
            raise DatabaseLoaderError(
                f"Database schema file not found: {schema_path}"
            )

        # --------------------------------------------------
        # 2. Read schema.sql
        # --------------------------------------------------

        schema_sql = schema_path.read_text(encoding="utf-8")

        # Remove full-line SQL comments.
        schema_sql = re.sub(
            r"(?m)^\s*(--|#).*?$",
            "",
            schema_sql
        )

        # Split the simple SQL script into individual statements.
        statements = [
            statement.strip()
            for statement in schema_sql.split(";")
            if statement.strip()
        ]

        if not statements:
            raise DatabaseLoaderError(
                "schema.sql does not contain any SQL statements."
            )

        # --------------------------------------------------
        # 3. Connect to MySQL server WITHOUT a database
        # --------------------------------------------------

        connection = mysql.connector.connect(
            host=settings.host,
            port=settings.port,
            user=settings.user,
            password=settings.password,
            charset="utf8mb4",
            autocommit=True,
            connection_timeout=getattr(
                settings, "connect_timeout", 10
            ),
        )

        cursor = connection.cursor()

        LOGGER.info("Connected to MySQL server.")

        # --------------------------------------------------
        # 4. Execute schema statements sequentially
        # --------------------------------------------------

        for statement in statements:
            cursor.execute(statement)

            LOGGER.info(
                "Executed schema statement: %s",
                statement.splitlines()[-1][:100]
            )

        # --------------------------------------------------
        # 5. Verify target database and table
        # --------------------------------------------------

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s
              AND TABLE_NAME = %s
            """,
            (settings.database, TARGET_TABLE),
        )

        result = cursor.fetchone()

        if not result or result[0] != 1:
            raise DatabaseLoaderError(
                f"Table {TARGET_TABLE!r} was not created "
                f"in database {settings.database!r}."
            )

        LOGGER.info(
            "Database initialisation successful: %s.%s",
            settings.database,
            TARGET_TABLE,
        )

    except DatabaseLoaderError:
        raise

    except mysql.connector.Error as exc:
        raise DatabaseLoaderError(
            f"MySQL database initialisation failed: {exc}"
        ) from exc

    except OSError as exc:
        raise DatabaseLoaderError(
            f"Could not read schema file: {exc}"
        ) from exc

    finally:
        if cursor is not None:
            cursor.close()

        if connection is not None and connection.is_connected():
            connection.close()


# --------------------------------------------------------------------------- #
# Existing-row classification synchronisation
# --------------------------------------------------------------------------- #

def synchronize_transaction_classifications(
    csv_path: Path | str,
    project_root: Optional[Path | str] = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    connection_factory: Callable[[DatabaseSettings], Any] = get_database_connection,
) -> dict[str, int]:
    """Synchronise classification fields for already-loaded source transactions.

    This is deliberately an UPDATE-only operation. It matches rows by the
    immutable source lineage key (source_file, source_row_number), preserves
    transaction IDs and all non-classification financial/source fields, and
    rolls back the entire operation if any source row cannot be matched.

    The temporary staging table makes matching set-based and avoids issuing
    one UPDATE per source row. It is connection-local and is dropped when the
    connection closes. No permanent schema change is required.
    """
    root = find_project_root(project_root)
    settings, _ = load_database_settings(root)
    path = Path(csv_path).expanduser().resolve()
    size = _validate_batch_size(batch_size)
    required = (
        "source_file", "source_row_number", "transaction_type", "is_cancelled",
        "is_return", "is_sale", "return_value", "gross_sales_value",
    )
    header, file_counts, total_rows = inspect_csv(path)
    missing = [column for column in required if column not in header]
    if missing:
        raise DatabaseLoaderError(
            f"Classification synchronisation CSV is missing required columns: {missing}"
        )

    connection = None
    cursor = None
    lock_name = f"{settings.database}.{TARGET_TABLE}.classification_sync"
    lock_acquired = False
    transaction_started = False
    stage_table = "tmp_transaction_classification_sync"

    try:
        connection = connection_factory(settings)
        cursor = connection.cursor()
        cursor.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
        lock_row = cursor.fetchone()
        if not lock_row or lock_row[0] != 1:
            raise DatabaseLoaderError(
                "Another transaction classification synchronisation is already running."
            )
        lock_acquired = True

        # A temporary table is session-local; it does not alter the permanent schema.
        cursor.execute(f"DROP TEMPORARY TABLE IF EXISTS `{stage_table}`")
        cursor.execute(
            f"""CREATE TEMPORARY TABLE `{stage_table}` (
                source_file VARCHAR(255) NOT NULL,
                source_row_number BIGINT NOT NULL,
                transaction_type VARCHAR(30) NOT NULL,
                is_cancelled TINYINT(1) NOT NULL,
                is_return TINYINT(1) NOT NULL,
                is_sale TINYINT(1) NOT NULL,
                return_value DECIMAL(18,4) NOT NULL,
                gross_sales_value DECIMAL(18,4) NOT NULL,
                PRIMARY KEY (source_file, source_row_number)
            ) ENGINE=InnoDB"""
        )

        stage_columns = required
        insert_sql = (
            f"INSERT INTO `{stage_table}` "
            f"({', '.join(_quote(c) for c in stage_columns)}) "
            f"VALUES ({', '.join(['%s'] * len(stage_columns))})"
        )
        staged = 0
        for chunk in load_processed_data(path, stage_columns, size):
            records = prepare_records_for_insertion(chunk, stage_columns)
            if records:
                cursor.executemany(insert_sql, records)
                staged += len(records)

        if staged != total_rows:
            raise DatabaseLoaderError(
                f"Staging row-count mismatch: staged={staged}, expected={total_rows}"
            )

        # Confirm every source row exists exactly once in the target before updating.
        cursor.execute(f"SELECT COUNT(*) FROM `{stage_table}`")
        staged_count = int(cursor.fetchone()[0])
        cursor.execute(
            f"""SELECT COUNT(*)
                FROM `{stage_table}` AS s
                LEFT JOIN `{TARGET_TABLE}` AS t
                  ON t.source_file = s.source_file
                 AND t.source_row_number = s.source_row_number
                WHERE t.transaction_id IS NULL"""
        )
        missing_target_rows = int(cursor.fetchone()[0])
        cursor.execute(
            f"""SELECT COUNT(*)
                FROM `{TARGET_TABLE}` AS t
                INNER JOIN `{stage_table}` AS s
                  ON t.source_file = s.source_file
                 AND t.source_row_number = s.source_row_number"""
        )
        matched_rows = int(cursor.fetchone()[0])
        if missing_target_rows or matched_rows != total_rows or staged_count != total_rows:
            raise DatabaseLoaderError(
                "Classification synchronisation lineage check failed: "
                f"staged={staged_count:,}, expected={total_rows:,}, "
                f"matched={matched_rows:,}, missing={missing_target_rows:,}. "
                "No permanent transaction rows were changed."
            )

        connection.commit()  # close staging transaction before explicit update transaction
        connection.start_transaction()
        transaction_started = True
        cursor.execute(
            f"""UPDATE `{TARGET_TABLE}` AS t
                INNER JOIN `{stage_table}` AS s
                  ON t.source_file = s.source_file
                 AND t.source_row_number = s.source_row_number
                SET t.transaction_type = s.transaction_type,
                    t.is_cancelled = s.is_cancelled,
                    t.is_return = s.is_return,
                    t.is_sale = s.is_sale,
                    t.return_value = s.return_value,
                    t.gross_sales_value = s.gross_sales_value
                WHERE NOT (t.transaction_type <=> s.transaction_type)
                   OR NOT (t.is_cancelled <=> s.is_cancelled)
                   OR NOT (t.is_return <=> s.is_return)
                   OR NOT (t.is_sale <=> s.is_sale)
                   OR NOT (t.return_value <=> s.return_value)
                   OR NOT (t.gross_sales_value <=> s.gross_sales_value)"""
        )
        rows_affected = int(cursor.rowcount if cursor.rowcount is not None else 0)

        # Confirm that every staged row still has a target match and that the
        # stored classifications now equal the staging values (NULL-safe).
        cursor.execute(
            f"""SELECT COUNT(*)
                FROM `{TARGET_TABLE}` AS t
                INNER JOIN `{stage_table}` AS s
                  ON t.source_file = s.source_file
                 AND t.source_row_number = s.source_row_number
                WHERE NOT (t.transaction_type <=> s.transaction_type)
                   OR NOT (t.is_cancelled <=> s.is_cancelled)
                   OR NOT (t.is_return <=> s.is_return)
                   OR NOT (t.is_sale <=> s.is_sale)
                   OR NOT (t.return_value <=> s.return_value)
                   OR NOT (t.gross_sales_value <=> s.gross_sales_value)"""
        )
        mismatched_rows = int(cursor.fetchone()[0])
        if mismatched_rows:
            raise DatabaseLoaderError(
                f"Classification post-update check failed for {mismatched_rows:,} rows."
            )

        connection.commit()
        transaction_started = False
        result = {
            "source_rows": total_rows,
            "matched_rows": matched_rows,
            "rows_changed": rows_affected,
            "rows_mismatched": mismatched_rows,
        }
        LOGGER.info("Transaction classifications synchronised: %s", result)
        return result

    except Exception:
        if connection is not None and transaction_started:
            connection.rollback()
        LOGGER.exception("Transaction classification synchronisation failed")
        raise
    finally:
        if cursor is not None and lock_acquired:
            try:
                cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                cursor.fetchone()
            except Exception:
                LOGGER.warning("Could not release classification sync lock", exc_info=True)
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                LOGGER.warning("Could not close classification sync cursor", exc_info=True)
        if connection is not None:
            try:
                connection.close()
            except Exception:
                LOGGER.warning("Could not close classification sync connection", exc_info=True)


# --------------------------------------------------------------------------- #
# Main loading function
# --------------------------------------------------------------------------- #

def load_transactions_to_database(
    csv_path: Optional[Path | str] = None,
    batch_size: Optional[int] = None,
    on_existing: Optional[str] = None,
    project_root: Optional[Path | str] = None,
    connection_factory: Callable[[DatabaseSettings], Any] = get_database_connection,
) -> LoadSummary:
    """Load ``cleaned_transactions.csv`` into ``fact_transactions``.

    Call this from ``main.py`` after the validation stage has passed. It does not
    run any part of the ETL pipeline. It never raises for load problems: check
    ``summary.status`` (``"success"``, ``"skipped"`` or ``"failed"``) and
    ``summary.error``.

    Args:
        csv_path: Override the input CSV (default from config / ``data/processed``).
        batch_size: Rows per batch (default 5,000 or ``DB_BATCH_SIZE``).
        on_existing: ``"skip"`` | ``"fail"`` | ``"replace"`` (see module docstring).
        project_root: Override project root auto-detection.
        connection_factory: Callable returning a DB-API connection (for testing).

    Returns:
        :class:`LoadSummary`.
    """
    started = time.perf_counter()
    summary = LoadSummary()
    connection: Any = None
    cursor: Any = None
    lock_name: Optional[str] = None
    in_transaction = False

    try:
        root = find_project_root(project_root)
        settings, options = load_database_settings(root)
        # Initialise database and tables before connecting to the target database.
        initialize_database(settings, root)

        # Continue with the existing loading process.
        path = Path(csv_path).expanduser().resolve() if csv_path else options["csv_path"]
        size = _validate_batch_size(batch_size) if batch_size is not None else options["batch_size"]
        mode = _validate_on_existing(on_existing.lower()) if on_existing else options["on_existing"]
        summary.input_file, summary.on_existing = str(path), mode

        LOGGER.info("Database load started (mode=%s, batch size=%s)", mode, f"{size:,}")
        LOGGER.info("Input file: %s", path)
        header, file_counts, total_rows = inspect_csv(path)
        summary.source_files = file_counts
        LOGGER.info("Records in input file: %s (source files: %s)", f"{total_rows:,}", file_counts)

        connection = connection_factory(settings)
        cursor = connection.cursor()

        # One loader at a time.
        lock_name = f"{settings.database}.{TARGET_TABLE}.load"
        cursor.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
        if cursor.fetchone()[0] != 1:
            lock_name = None
            raise DatabaseLoaderError("Another load of fact_transactions is already running")

        columns, skipped = _resolve_insert_columns(cursor, header)
        summary.columns_loaded, summary.columns_skipped = columns, skipped
        if skipped:
            LOGGER.warning("CSV columns not present in %s and not loaded: %s", TARGET_TABLE, skipped)

        # Duplicate-load check on the lineage key.
        files = list(file_counts)
        existing = _count_existing_rows(cursor, files)
        overlapping = [f for f in files if existing.get(f, 0) > 0]
        fully_loaded = [f for f in files if existing.get(f, 0) == file_counts[f]]
        connection.commit()  # end the read-only snapshot before the load transaction

        if overlapping and mode == "fail":
            raise DatabaseLoaderError(f"Source file(s) already present in {TARGET_TABLE}: "
                                      f"{ {f: existing[f] for f in overlapping} }")
        if overlapping and mode == "skip":
            if len(fully_loaded) == len(files):
                summary.status = "skipped"
                LOGGER.info("All source files are already fully loaded; nothing to do")
                return summary
            raise DatabaseLoaderError(
                f"Source files only partly present in {TARGET_TABLE} "
                f"(existing rows: {existing}; file rows: {file_counts}); "
                "re-run with on_existing='replace' to reload them"
            )

        # Load transaction: replace (optional) + insert + reconcile, then commit.
        connection.start_transaction()
        in_transaction = True
        LOGGER.info("Transaction started")
        if overlapping:
            placeholders = ", ".join(["%s"] * len(overlapping))

            if mode == "replace":
                cursor.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM fact_actuals AS a
                    INNER JOIN fact_transactions AS t
                        ON t.transaction_id = a.transaction_id
                    WHERE t.source_file IN ({placeholders})
                    """,
                    tuple(overlapping),
                )

                referenced_rows = int(cursor.fetchone()[0])

                if referenced_rows > 0:
                    raise DatabaseLoaderError(
                        f"Replace blocked: {referenced_rows:,} reporting "
                        "records reference these source transactions. "
                        "Existing transaction and reporting data was preserved."
                    )

            cursor.execute(
                f"DELETE FROM {_quote(TARGET_TABLE)} "
                f"WHERE `source_file` IN ({placeholders})",
                tuple(overlapping),
            )
            summary.rows_replaced = int(cursor.rowcount)
            LOGGER.info("Replace mode: deleted %s existing rows for %s",
                        f"{summary.rows_replaced:,}", overlapping)

        batches = (prepare_records_for_insertion(chunk, columns)
                   for chunk in load_processed_data(path, columns, size))
        read, inserted, n_batches = insert_data_in_batches(cursor, columns, batches, total_rows)
        summary.records_read, summary.records_inserted, summary.batches = read, inserted, n_batches

        if read != total_rows or inserted != total_rows:
            raise DatabaseLoaderError(
                f"Row count mismatch: file={total_rows}, read={read}, inserted={inserted}")
        in_table = _count_rows_for_files(cursor, files)
        if in_table != total_rows:
            raise DatabaseLoaderError(
                f"Post-load reconciliation failed: table has {in_table} rows for these "
                f"source files, expected {total_rows}")

        connection.commit()
        in_transaction = False
        LOGGER.info("Transaction committed (%s rows)", f"{inserted:,}")
        summary.status = "success"

    except Exception as exc:  # noqa: BLE001 - reported in summary, logged with traceback
        summary.status = "failed"
        summary.error = {"type": type(exc).__name__, "message": str(exc)}
        LOGGER.exception("Database load failed: %s", exc)
        if connection is not None and in_transaction:
            try:
                connection.rollback()
                LOGGER.error("Transaction rolled back; no partial data was committed")
            except Exception as rollback_exc:  # noqa: BLE001
                LOGGER.error("Rollback failed: %s", rollback_exc)
                summary.error["message"] += f" (rollback also failed: {rollback_exc})"
        if summary.records_inserted:
            LOGGER.error("Rows inserted before the failure (%s) were NOT committed",
                         f"{summary.records_inserted:,}")
        summary.records_inserted = 0  # nothing was committed

    finally:
        if cursor is not None and lock_name:
            try:
                connection.rollback()  # never leave an open transaction holding the lock session
                cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                cursor.fetchone()
            except Exception as lock_exc:  # noqa: BLE001
                LOGGER.warning("Could not release load lock: %s", lock_exc)
        for resource, label in ((cursor, "cursor"), (connection, "connection")):
            if resource is not None:
                try:
                    resource.close()
                except Exception as close_exc:  # noqa: BLE001
                    LOGGER.warning("Error closing %s: %s", label, close_exc)
        summary.duration_seconds = round(time.perf_counter() - started, 2)
        LOGGER.info(
            "Database load finished: status=%s, read=%s, inserted=%s, batches=%s, duration=%.2fs",
            summary.status, f"{summary.records_read:,}", f"{summary.records_inserted:,}",
            summary.batches, summary.duration_seconds,
        )
    return summary


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #

def _configure_standalone_logging(project_root: Path) -> None:
    """Add file + console logging ONLY if the application has not configured any."""
    if logging.getLogger().handlers or LOGGER.handlers:
        return
    log_file = project_root / LOG_PATH
    log_file.parent.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s.%(funcName)s | %(message)s")
    for handler in (logging.FileHandler(log_file, encoding="utf-8"),
                    logging.StreamHandler(sys.stdout)):
        handler.setFormatter(formatter)
        LOGGER.addHandler(handler)
    LOGGER.setLevel(logging.INFO)


def main(
    on_existing: Optional[str] = None,
    batch_size: Optional[int] = None,
    csv_path: Optional[Path | str] = None,
) -> LoadSummary:
    """Run the loader (configuring logging only if none exists) and return the summary."""
    _configure_standalone_logging(find_project_root())
    return load_transactions_to_database(
        csv_path=csv_path, batch_size=batch_size, on_existing=on_existing)


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load cleaned transactions into MySQL")
    parser.add_argument("--on-existing", choices=VALID_ON_EXISTING, default=None,
                        help="What to do if the source files are already loaded (default: skip)")
    parser.add_argument("--batch-size", type=int, default=None, help="Rows per batch")
    parser.add_argument("--csv", type=Path, default=None, help="Override input CSV path")
    return parser.parse_args(argv)


if __name__ == "__main__":
    _args = _parse_args()
    _summary = main(_args.on_existing, _args.batch_size, _args.csv)
    sys.exit(0 if _summary.status in ("success", "skipped") else 1)
