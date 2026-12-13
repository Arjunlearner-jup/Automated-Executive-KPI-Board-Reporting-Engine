"""
ingest.py - Extract / standardise / validate / transform step for the
Automated Executive KPI & Board Reporting Engine (Online Retail II).

Responsibilities
----------------
* Locate and read the two Online Retail II CSV files.
* Standardise column names, convert data types and apply the business
  validation rules.
* Split the data into valid (clean) and quarantined records.
* Derive transaction-level fields (values, sale / return / cancellation
  classification, reporting period fields, data-quality flags).
* Write ``cleaned_transactions.csv`` and ``quarantine_rows.csv`` and an
  ingestion log.

Out of scope (handled by other modules)
---------------------------------------
* Database (MySQL) operations.
* KPI calculations.

Typical use
-----------
Command line (from the project root)::

    python ingest.py

From ``main.py``::

    import ingest

    result = ingest.run_ingestion()      # extract + transform + save + log
    clean_df = result.clean              # cleaned transactions
    quarantine_df = result.quarantine    # rejected rows (+ quarantine_reason)
    summary = result.summary             # dict of counts / output paths

    # or simply:
    clean_df = ingest.main()             # returns the cleaned DataFrame

    # Transform only, with no file output:
    clean_df, quarantine_df, summary = ingest.extract_and_transform()
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Optional, Sequence

import numpy as np
import pandas as pd

__all__ = [
    "IngestionError",
    "IngestionResult",
    "get_source_paths",
    "load_retail_csvs",
    "standardise_columns",
    "convert_data_types",
    "validate_data",
    "transform_transactions",
    "save_processed_data",
    "log_execution_summary",
    "extract_and_transform",
    "run_ingestion",
    "main",
]

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

LOGGER_NAME = "ingest"
LOGGER = logging.getLogger(LOGGER_NAME)

SOURCE_FILENAMES: tuple[str, ...] = (
    "online_retail_II_2009_2010.csv",
    "online_retail_II_2010_2011.csv",
)
RAW_DIR = Path("data") / "raw"
FALLBACK_DIR = Path("data")
PROCESSED_PATH = Path("data") / "processed" / "cleaned_transactions.csv"
QUARANTINE_PATH = Path("data") / "quarantine" / "quarantine_rows.csv"
LOG_PATH = Path("logs") / "ingestion.log"

CSV_ENCODING = "utf-8-sig"          # strips the UTF-8 BOM
CSV_FALLBACK_ENCODING = "cp1252"    # only used if utf-8 decoding fails
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Compact (lower-case, alphanumeric-only) header key -> standard column name.
# Standard names are included so that standardise_columns() is idempotent.
COLUMN_MAP: dict[str, str] = {
    "invoice": "invoice_no",
    "invoiceno": "invoice_no",
    "stockcode": "stock_code",
    "description": "description",
    "quantity": "quantity",
    "invoicedate": "invoice_date",
    "price": "unit_price",
    "unitprice": "unit_price",
    "customerid": "customer_id",
    "country": "country",
}
REQUIRED_COLUMNS: tuple[str, ...] = (
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
)
TRACE_COLUMNS: tuple[str, ...] = ("source_file", "source_row_number")
RAW_COLUMNS: tuple[str, ...] = ("raw_invoice_date", "raw_quantity", "raw_unit_price")

UNSPECIFIED_COUNTRY = "Unspecified"
# Standard product codes: five digits optionally followed by 1-2 letters.
STANDARD_STOCK_CODE_PATTERN = r"\d{5}[A-Z]{0,2}"

# Flags added during validation (present on clean AND quarantined rows).
VALIDATION_FLAG_COLUMNS: tuple[str, ...] = (
    "is_negative_unit_price",
    "is_missing_customer_id",
    "is_missing_description",
    "is_missing_country",
)

CLEAN_COLUMNS: tuple[str, ...] = (
    *TRACE_COLUMNS,
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
    "transaction_value",
    "transaction_type",
    "is_cancelled",
    "is_return",
    "is_sale",
    "return_value",
    "gross_sales_value",
    "year_month",
    "year",
    "month",
    "month_name",
    "is_non_product_code",
    "is_zero_price",
    "is_missing_customer_id",
    "is_missing_description",
    "is_missing_country",
    "is_potential_duplicate",
)
QUARANTINE_COLUMNS: tuple[str, ...] = (
    *TRACE_COLUMNS,
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
    *RAW_COLUMNS,
    *VALIDATION_FLAG_COLUMNS,
    "quarantine_reason",
)

DUPLICATE_KEY_COLUMNS: tuple[str, ...] = REQUIRED_COLUMNS


class IngestionError(RuntimeError):
    """Raised for unrecoverable ingestion problems (missing file, bad schema...)."""


@dataclass(eq=False)
class IngestionResult:
    """Container returned by :func:`extract_and_transform` / :func:`run_ingestion`.

    Attributes:
        clean: Valid, transformed transactions.
        quarantine: Rejected transactions with a ``quarantine_reason`` column.
        summary: Execution summary (counts, file names, output paths, timings).

    The object can be unpacked: ``clean, quarantine, summary = result``.
    """

    clean: pd.DataFrame
    quarantine: pd.DataFrame
    summary: dict[str, Any]

    def __iter__(self) -> Iterator[Any]:
        yield self.clean
        yield self.quarantine
        yield self.summary


# --------------------------------------------------------------------------- #
# Logging / project layout helpers
# --------------------------------------------------------------------------- #

def find_project_root(explicit: Optional[Path | str] = None) -> Path:
    """Determine the project root directory.

    Order of precedence: explicit argument, ``RETAIL_PROJECT_ROOT`` environment
    variable, the first of (script folder, its parent, current directory) that
    contains a ``data`` folder, otherwise the script folder.
    """
    if explicit:
        return Path(explicit).expanduser().resolve()
    env_root = os.environ.get("RETAIL_PROJECT_ROOT")
    if env_root:
        return Path(env_root).expanduser().resolve()

    script_dir = Path(__file__).resolve().parent
    for candidate in (script_dir, script_dir.parent, Path.cwd()):
        if (candidate / "data").is_dir():
            return candidate
    return script_dir


def configure_logging(project_root: Path) -> logging.Logger:
    """Configure file + console logging for this module (idempotent).

    Writes to ``<project_root>/logs/ingestion.log`` (UTF-8). Existing handlers
    installed by an earlier call are replaced, so repeated imports/calls never
    produce duplicate log lines.
    """
    log_file = project_root / LOG_PATH
    log_file.parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    for handler in list(logger.handlers):
        if getattr(handler, "_ingest_handler", False):
            logger.removeHandler(handler)
            handler.close()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s.%(funcName)s | %(message)s"
    )
    file_handler = logging.FileHandler(log_file, mode="a", encoding="utf-8")
    console_handler = logging.StreamHandler(sys.stdout)
    for handler in (file_handler, console_handler):
        handler.setFormatter(formatter)
        handler._ingest_handler = True  # type: ignore[attr-defined]
        logger.addHandler(handler)
    return logger


# --------------------------------------------------------------------------- #
# Small internal helpers
# --------------------------------------------------------------------------- #

def _compact_key(name: object) -> str:
    """Lower-case a header and drop BOMs, whitespace and separators."""
    return re.sub(r"[^0-9a-z]", "", str(name).replace("\ufeff", "").lower())


def _snake_case(name: object) -> str:
    """Convert an arbitrary header to snake_case (used for unknown columns)."""
    text = str(name).replace("\ufeff", "").strip().lower()
    return re.sub(r"[^0-9a-z]+", "_", text).strip("_")


def _clean_text(series: pd.Series) -> pd.Series:
    """Strip whitespace and turn empty strings into ``<NA>`` (pandas string dtype)."""
    text = series.astype("string").str.strip()
    return text.where(text.str.len().fillna(0) > 0)


def _to_numeric(raw: pd.Series) -> pd.Series:
    """Convert a cleaned string series to float64; invalid/blank values -> NaN."""
    values = raw.astype(object).where(raw.notna(), None)
    numeric = pd.to_numeric(values, errors="coerce").astype("float64")
    return numeric.where(np.isfinite(numeric))


def _parse_dates(raw: pd.Series) -> pd.Series:
    """Parse invoice dates; unparseable/blank values become NaT.

    Tries the dataset's native format first (fast), then a tolerant
    parse for whatever is left.
    """
    parsed = pd.to_datetime(raw, format=DATE_FORMAT, errors="coerce")
    leftover = parsed.isna() & raw.notna()
    if leftover.any():
        parsed.loc[leftover] = pd.to_datetime(
            raw[leftover].astype(object), errors="coerce"
        )
    return parsed


# --------------------------------------------------------------------------- #
# A. Extract
# --------------------------------------------------------------------------- #

def get_source_paths(
    project_root: Path,
    filenames: Sequence[str] = SOURCE_FILENAMES,
) -> list[Path]:
    """Locate the source CSV files.

    Looks in ``data/raw/`` first and falls back to ``data/``.

    Raises:
        FileNotFoundError: if any file cannot be found (all searched
            locations are listed in the message).
    """
    search_dirs = [project_root / RAW_DIR, project_root / FALLBACK_DIR]
    found: list[Path] = []
    missing: list[str] = []
    for name in filenames:
        match = next((d / name for d in search_dirs if (d / name).is_file()), None)
        if match is None:
            missing.append(name)
        else:
            found.append(match)
            LOGGER.info("Located source file: %s", match)

    if missing:
        searched = ", ".join(str(d) for d in search_dirs)
        raise FileNotFoundError(
            f"Missing source file(s): {', '.join(missing)}. Searched: {searched}"
        )
    return found


def standardise_columns(df: pd.DataFrame, source: str = "dataframe") -> pd.DataFrame:
    """Rename source columns to the standard snake_case names.

    BOM characters, whitespace and inconsistent separators in the headers are
    ignored when matching (e.g. ``"Customer ID"``, ``"Customer_ID"`` and
    ``"\\ufeffCustomerID"`` all map to ``customer_id``). Unrecognised columns
    are snake_cased. The function is idempotent.

    Raises:
        IngestionError: if a required column is missing or headers collide.
    """
    rename = {col: COLUMN_MAP.get(_compact_key(col), _snake_case(col)) for col in df.columns}
    renamed = df.rename(columns=rename)

    duplicated = renamed.columns[renamed.columns.duplicated()].unique().tolist()
    if duplicated:
        raise IngestionError(f"{source}: duplicate columns after standardisation: {duplicated}")

    missing = [c for c in REQUIRED_COLUMNS if c not in renamed.columns]
    if missing:
        raise IngestionError(
            f"{source}: required column(s) missing: {missing}. "
            f"Columns found: {list(df.columns)}"
        )
    return renamed


def _read_one_csv(path: Path) -> pd.DataFrame:
    """Read a single CSV as strings (no type inference, no NA coercion)."""
    read_kwargs: dict[str, Any] = dict(dtype=str, keep_default_na=False, na_values=[])
    try:
        try:
            return pd.read_csv(path, encoding=CSV_ENCODING, **read_kwargs)
        except UnicodeDecodeError:
            LOGGER.warning(
                "%s is not valid UTF-8; retrying with %s", path.name, CSV_FALLBACK_ENCODING
            )
            return pd.read_csv(path, encoding=CSV_FALLBACK_ENCODING, **read_kwargs)
    except pd.errors.EmptyDataError as exc:
        raise IngestionError(f"{path.name}: file is empty") from exc
    except pd.errors.ParserError as exc:
        raise IngestionError(f"{path.name}: malformed CSV ({exc})") from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise IngestionError(f"{path.name}: cannot be read ({exc})") from exc


def load_retail_csvs(paths: Sequence[Path]) -> pd.DataFrame:
    """Read and combine the source CSV files.

    Each file is read as text, its headers are standardised and validated, and
    two traceability columns are added:

    * ``source_file`` - file name the row came from.
    * ``source_row_number`` - 1-based data-row position within that file
      (excluding the header, so spreadsheet/CSV line number = value + 1).

    Returns:
        Combined DataFrame with the 8 standard columns plus traceability columns.
    """
    frames: list[pd.DataFrame] = []
    for path in paths:
        raw = _read_one_csv(path)
        frame = standardise_columns(raw, source=path.name)[list(REQUIRED_COLUMNS)]
        frame.insert(0, "source_row_number", np.arange(1, len(frame) + 1, dtype="int64"))
        frame.insert(0, "source_file", path.name)
        if frame.empty:
            LOGGER.warning("%s contains a header but no data rows", path.name)
        LOGGER.info("Extracted %s records from %s", f"{len(frame):,}", path.name)
        frames.append(frame)

    if not frames:
        raise IngestionError("No source files supplied")

    combined = pd.concat(frames, ignore_index=True)
    LOGGER.info("Combined dataset: %s records", f"{len(combined):,}")
    return combined


# --------------------------------------------------------------------------- #
# C. Data type conversion
# --------------------------------------------------------------------------- #

def convert_data_types(df: pd.DataFrame) -> pd.DataFrame:
    """Convert columns to analysis types without ever raising on bad values.

    * Text columns -> pandas ``string`` (blank -> ``<NA>``); ``customer_id`` has
      a trailing ``.0`` removed (e.g. ``13085.0`` -> ``13085``) and stays text.
    * ``quantity`` -> ``Int64`` (non-integer / non-numeric -> ``<NA>``).
    * ``unit_price`` -> ``float64`` (non-numeric -> ``NaN``).
    * ``invoice_date`` -> ``datetime64[ns]`` (invalid -> ``NaT``).

    The cleaned raw text of the three fields that can fail conversion is kept in
    ``raw_invoice_date`` / ``raw_quantity`` / ``raw_unit_price`` so that
    :func:`validate_data` can distinguish *missing* from *invalid* values and so
    quarantined rows show what the source actually contained.
    """
    out = df.copy()

    for col in ("invoice_no", "stock_code", "description", "country"):
        out[col] = _clean_text(out[col])
    out["stock_code"] = out["stock_code"].str.upper()
    out["customer_id"] = _clean_text(out["customer_id"]).str.replace(r"\.0+$", "", regex=True)

    out["raw_quantity"] = _clean_text(out["quantity"])
    out["raw_unit_price"] = _clean_text(out["unit_price"])
    out["raw_invoice_date"] = _clean_text(out["invoice_date"])

    qty = _to_numeric(out["raw_quantity"])
    is_whole = qty.notna() & (qty == np.floor(qty))
    out["quantity"] = qty.where(is_whole).astype("Int64")
    out["unit_price"] = _to_numeric(out["raw_unit_price"])
    out["invoice_date"] = _parse_dates(out["raw_invoice_date"])
    return out


# --------------------------------------------------------------------------- #
# D/F. Validation and quarantine
# --------------------------------------------------------------------------- #

def validate_data(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply the business rules and split into clean and quarantined records.

    Quarantine (all failing reasons are listed, separated by ``"; "``):
    ``missing_invoice_no``, ``missing_stock_code``, ``invalid_invoice_date``,
    ``missing_quantity``, ``invalid_quantity``, ``zero_quantity``,
    ``missing_unit_price``, ``invalid_unit_price``, ``negative_unit_price``.

    Retained (and flagged where relevant): missing customer id, missing
    description, missing country (replaced with ``Unspecified``), negative
    quantity, zero price, cancelled invoices. No duplicate rows are removed.

    Returns:
        ``(clean_df, quarantine_df)``; row counts always reconcile.

    Raises:
        IngestionError: if ``len(df) != len(clean) + len(quarantine)``.
    """
    df = df.copy()

    # Retain-and-flag rules (applied to every row, clean or quarantined).
    df["is_missing_customer_id"] = df["customer_id"].isna()
    df["is_missing_description"] = df["description"].isna()
    df["is_missing_country"] = df["country"].isna()
    df["country"] = df["country"].fillna(UNSPECIFIED_COUNTRY)
    df["is_negative_unit_price"] = (df["unit_price"] < 0).fillna(False).astype(bool)

    qty_missing = df["raw_quantity"].isna()
    price_missing = df["raw_unit_price"].isna()
    rules: dict[str, pd.Series] = {
        "missing_invoice_no": df["invoice_no"].isna(),
        "missing_stock_code": df["stock_code"].isna(),
        "invalid_invoice_date": df["invoice_date"].isna(),
        "missing_quantity": qty_missing,
        "invalid_quantity": ~qty_missing & df["quantity"].isna(),
        "zero_quantity": (df["quantity"] == 0).fillna(False).astype(bool),
        "missing_unit_price": price_missing,
        "invalid_unit_price": ~price_missing & df["unit_price"].isna(),
        "negative_unit_price": df["is_negative_unit_price"],
    }
    failures = pd.DataFrame(rules)
    rejected = failures.any(axis=1)

    reasons = pd.Series(pd.NA, index=df.index, dtype="string")
    if rejected.any():
        failed = failures[rejected]
        names = np.array(failed.columns)
        reasons.loc[rejected] = [
            "; ".join(names[row]) for row in failed.to_numpy()
        ]
    df["quarantine_reason"] = reasons

    quarantine = df.loc[rejected, list(QUARANTINE_COLUMNS)].copy()
    clean = df.loc[~rejected].drop(columns=[*RAW_COLUMNS, "quarantine_reason"]).copy()

    if len(df) != len(clean) + len(quarantine):  # defensive reconciliation
        raise IngestionError(
            f"Record reconciliation failed: raw={len(df)}, "
            f"clean={len(clean)}, quarantined={len(quarantine)}"
        )
    return clean, quarantine


# --------------------------------------------------------------------------- #
# E. Transaction transformation
# --------------------------------------------------------------------------- #

def transform_transactions(clean: pd.DataFrame) -> pd.DataFrame:
    """Derive transaction-level fields on validated records.

    Classification (one value per row, so nothing is counted twice):

    * ``is_cancelled`` - invoice number starts with ``C``.
    * ``is_return``    - negative quantity, non-cancelled, non-zero transaction
      value, identified customer, and not an operational stock adjustment.
    * ``is_unlinked_negative`` - negative quantity that does not meet the
      confirmed customer-return conditions; retained for audit and reconciliation.
    * ``is_sale``      - quantity > 0 and invoice not cancelled.
    * ``transaction_type`` - cancellation, return, unlinked_negative, sale, other
      (mutually exclusive convenience label).

    Values:

    * ``transaction_value`` = quantity x unit_price (rounded to 4 d.p. to
      remove floating-point noise only).
    * ``gross_sales_value`` = transaction_value for ``is_sale`` rows, else 0.
    * ``return_value`` = abs(transaction_value) for ``is_return`` rows, else 0.

    Zero-price rows, non-product stock codes and rows with a missing customer
    are flagged, not excluded, so the KPI module can decide how to treat them.
    ``is_potential_duplicate`` marks rows identical on all business fields; it
    is a flag only - no rows are removed.
    """
    df = clean.copy()

    df["quantity"] = df["quantity"].astype("int64")
    df["transaction_value"] = (df["quantity"] * df["unit_price"]).round(4) + 0.0  # + 0.0 turns -0.0 into 0.0

    df["is_cancelled"] = df["invoice_no"].str.upper().str.startswith("C").astype(bool)

    # A negative quantity alone is not sufficient evidence of a customer return.
    # Require a non-zero line value, an identified customer, and no known
    # operational stock-adjustment description.
    has_customer = (
        df["customer_id"].notna()
        & df["customer_id"].astype("string").str.strip().ne("").fillna(False)
    )
    operational_adjustment = df["description"].fillna("").astype("string").str.contains(
        r"incorrectly put back into stock|damages?|samples?|unsaleable|destroyed|stock check|oopsy?|adjustment|wet pallet|wrongly coded|missing|lost|crushed|smashed|damaged",
        case=False,
        na=False,
        regex=True,
    )

    negative_quantity = df["quantity"] < 0
    df["is_return"] = (
        negative_quantity
        & ~df["is_cancelled"]
        & df["transaction_value"].ne(0)
        & has_customer
        & ~operational_adjustment
    )
    is_unlinked_negative = (
        negative_quantity
        & ~df["is_cancelled"]
        & ~df["is_return"]
    )

    df["is_sale"] = (df["quantity"] > 0) & ~df["is_cancelled"]
    df["transaction_type"] = np.select(
        [
            df["is_cancelled"],
            df["is_return"],
            is_unlinked_negative,
            df["is_sale"],
        ],
        [
            "cancellation",
            "return",
            "unlinked_negative",
            "sale",
        ],
        default="other",
    )
    df["transaction_type"] = df["transaction_type"].astype("string")

    df["gross_sales_value"] = df["transaction_value"].where(df["is_sale"], 0.0)
    df["return_value"] = df["transaction_value"].abs().where(df["is_return"], 0.0)

    dates = df["invoice_date"].dt
    df["year_month"] = dates.strftime("%Y-%m").astype("string")
    df["year"] = dates.year.astype("int64")
    df["month"] = dates.month.astype("int64")
    df["month_name"] = dates.month_name().astype("string")

    df["is_non_product_code"] = ~df["stock_code"].str.fullmatch(
        STANDARD_STOCK_CODE_PATTERN
    ).astype(bool)
    df["is_zero_price"] = df["unit_price"] == 0
    df["is_potential_duplicate"] = df.duplicated(
        subset=list(DUPLICATE_KEY_COLUMNS), keep=False
    )

    return df[list(CLEAN_COLUMNS)]


# --------------------------------------------------------------------------- #
# Summary / orchestration
# --------------------------------------------------------------------------- #

def _build_summary(
    extracted: pd.DataFrame,
    clean: pd.DataFrame,
    quarantine: pd.DataFrame,
) -> dict[str, Any]:
    """Collect counts for the execution summary (JSON-serialisable values)."""
    reason_counts: dict[str, int] = {}
    if not quarantine.empty:
        exploded = quarantine["quarantine_reason"].str.split("; ").explode()
        reason_counts = {str(k): int(v) for k, v in exploded.value_counts().items()}

    date_min = clean["invoice_date"].min() if not clean.empty else pd.NaT
    date_max = clean["invoice_date"].max() if not clean.empty else pd.NaT

    return {
        "source_files": {
            str(k): int(v) for k, v in extracted["source_file"].value_counts(sort=False).items()
        },
        "records_extracted": int(len(extracted)),
        "records_clean": int(len(clean)),
        "records_quarantined": int(len(quarantine)),
        "reconciliation_ok": bool(len(extracted) == len(clean) + len(quarantine)),
        "quarantine_reason_counts": reason_counts,
        "missing_customer_id_clean": int(clean["is_missing_customer_id"].sum()),
        "sales_rows": int(clean["is_sale"].sum()),
        "return_rows": int(clean["is_return"].sum()),
        "unlinked_negative_rows": int(clean["transaction_type"].eq("unlinked_negative").sum()),
        "cancelled_rows": int(clean["is_cancelled"].sum()),
        "cancelled_invoices": int(clean.loc[clean["is_cancelled"], "invoice_no"].nunique()),
        "zero_price_rows": int(clean["is_zero_price"].sum()),
        "negative_price_quarantined": int(quarantine["is_negative_unit_price"].sum())
        if not quarantine.empty else 0,
        "non_product_code_rows": int(clean["is_non_product_code"].sum()),
        "missing_description_rows": int(clean["is_missing_description"].sum()),
        "missing_country_rows": int(clean["is_missing_country"].sum()),
        "potential_duplicate_rows": int(clean["is_potential_duplicate"].sum()),
        "invoice_date_min": None if pd.isna(date_min) else str(date_min),
        "invoice_date_max": None if pd.isna(date_max) else str(date_max),
    }


def extract_and_transform(project_root: Optional[Path | str] = None) -> IngestionResult:
    """Run extract -> standardise -> convert -> validate -> transform (no file output).

    Args:
        project_root: Project directory containing ``data/``. Auto-detected
            when omitted.

    Returns:
        :class:`IngestionResult` with ``.clean``, ``.quarantine`` and
        ``.summary`` (also unpackable as a 3-tuple).
    """
    root = find_project_root(project_root)
    paths = get_source_paths(root)
    extracted = load_retail_csvs(paths)          # columns are standardised per file
    converted = convert_data_types(extracted)
    clean, quarantine = validate_data(converted)
    clean = transform_transactions(clean)
    summary = _build_summary(extracted, clean, quarantine)
    return IngestionResult(clean=clean, quarantine=quarantine, summary=summary)


# --------------------------------------------------------------------------- #
# G. Export
# --------------------------------------------------------------------------- #

def save_processed_data(
    clean: pd.DataFrame,
    quarantine: pd.DataFrame,
    project_root: Optional[Path | str] = None,
) -> dict[str, Path]:
    """Write the clean and quarantine CSVs (UTF-8, no index), creating folders.

    The quarantine file is always written (header only when empty) so that
    downstream steps can rely on it existing.

    Returns:
        ``{"cleaned_transactions": Path, "quarantine_rows": Path}``
    """
    root = find_project_root(project_root)
    outputs = {
        "cleaned_transactions": root / PROCESSED_PATH,
        "quarantine_rows": root / QUARANTINE_PATH,
    }
    try:
        for path, frame in ((outputs["cleaned_transactions"], clean),
                            (outputs["quarantine_rows"], quarantine)):
            path.parent.mkdir(parents=True, exist_ok=True)
            frame.to_csv(path, index=False, encoding="utf-8", date_format=DATE_FORMAT)
            LOGGER.info("Wrote %s rows to %s", f"{len(frame):,}", path)
    except OSError as exc:
        raise IngestionError(f"Failed to write output files: {exc}") from exc
    return outputs


# --------------------------------------------------------------------------- #
# H. Logging of results
# --------------------------------------------------------------------------- #

def log_execution_summary(summary: dict[str, Any]) -> None:
    """Write the execution summary to the ingestion log."""
    LOGGER.info("---- Execution summary ----")
    for name, count in summary.get("source_files", {}).items():
        LOGGER.info("Source file %s: %s records", name, f"{count:,}")
    LOGGER.info("Records extracted: %s", f"{summary['records_extracted']:,}")
    LOGGER.info("Records cleaned: %s", f"{summary['records_clean']:,}")
    LOGGER.info("Records quarantined: %s", f"{summary['records_quarantined']:,}")
    LOGGER.info("Reconciliation (raw = clean + quarantine): %s",
                "OK" if summary["reconciliation_ok"] else "FAILED")
    for reason, count in summary.get("quarantine_reason_counts", {}).items():
        LOGGER.info("  quarantine reason %s: %s", reason, f"{count:,}")
    LOGGER.info("Missing Customer IDs (retained): %s", f"{summary['missing_customer_id_clean']:,}")
    LOGGER.info("Sales rows: %s", f"{summary['sales_rows']:,}")
    LOGGER.info("Confirmed customer return rows: %s", f"{summary['return_rows']:,}")
    LOGGER.info("Unlinked / operational negative rows: %s",
                f"{summary['unlinked_negative_rows']:,}")
    LOGGER.info("Cancelled rows: %s (distinct invoices: %s)",
                f"{summary['cancelled_rows']:,}", f"{summary['cancelled_invoices']:,}")
    LOGGER.info("Zero-price rows: %s", f"{summary['zero_price_rows']:,}")
    LOGGER.info("Negative-price rows quarantined: %s", f"{summary['negative_price_quarantined']:,}")
    LOGGER.info("Non-product stock-code rows: %s", f"{summary['non_product_code_rows']:,}")
    LOGGER.info("Potential duplicate rows (flagged, retained): %s",
                f"{summary['potential_duplicate_rows']:,}")
    LOGGER.info("Invoice date range: %s to %s",
                summary["invoice_date_min"], summary["invoice_date_max"])
    for name, path in summary.get("output_files", {}).items():
        LOGGER.info("Output %s: %s", name, path)


# --------------------------------------------------------------------------- #
# Entry points
# --------------------------------------------------------------------------- #

def run_ingestion(project_root: Optional[Path | str] = None) -> IngestionResult:
    """Full pipeline: configure logging, transform, save outputs, log summary.

    Exceptions are logged with a traceback and then re-raised.
    """
    root = find_project_root(project_root)
    configure_logging(root)
    started = time.perf_counter()
    LOGGER.info("Ingestion pipeline started (project root: %s)", root)
    try:
        result = extract_and_transform(root)
        outputs = save_processed_data(result.clean, result.quarantine, root)
        result.summary["output_files"] = {k: str(v) for k, v in outputs.items()}
        result.summary["log_file"] = str(root / LOG_PATH)
        result.summary["duration_seconds"] = round(time.perf_counter() - started, 2)
        log_execution_summary(result.summary)
    except Exception:
        LOGGER.exception("Ingestion pipeline FAILED")
        raise
    LOGGER.info("Ingestion pipeline completed in %.2f seconds",
                result.summary["duration_seconds"])
    return result


def main(project_root: Optional[Path | str] = None) -> pd.DataFrame:
    """Run the full pipeline and return the cleaned transactions DataFrame.

    For the quarantine rows and the execution summary call
    :func:`run_ingestion` (or :func:`extract_and_transform`) instead and read
    ``result.quarantine`` / ``result.summary``.
    """
    return run_ingestion(project_root).clean


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Online Retail II ingestion pipeline")
    parser.add_argument(
        "--project-root",
        type=Path,
        default=None,
        help="Project directory containing data/ (default: auto-detect)",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    _args = _parse_args()
    try:
        main(_args.project_root)
    except Exception:  # already logged with traceback by run_ingestion()
        sys.exit(1)
