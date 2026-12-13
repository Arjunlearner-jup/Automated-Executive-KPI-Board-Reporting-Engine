"""Calculate executive KPIs from cleaned, processed retail transactions.

This module:
- Reads processed data only; it does not read raw source files.
- Does not connect to MySQL.
- Calculates the 13 agreed executive KPIs.
- Excludes cancelled invoices from Gross Sales.
- Deducts credit notes (cancelled invoices with negative quantity) from
  Net Revenue, so that Net Revenue reflects value actually retained.
- Requires explicit return classification for customer returns.
- Keeps cancellations and unlinked negative transactions separate from
  customer returns.
- Excludes known operational adjustments from return deductions.
- Avoids claiming a return rate when original-order linkage is unavailable.
- Excludes non-product codes from the Top 10 Products ranking.
- Avoids comparing a partial latest month with a complete month.
- Reports a reconciliation of Gross Sales to Net Revenue.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import pandas as pd


class KPIDataError(ValueError):
    """Raised when input data cannot support a reliable KPI calculation."""


KPI_NAMES = (
    "net_revenue",
    "gross_sales",
    "total_orders",
    "total_customers",
    "average_order_value",
    "return_rate",
    "monthly_revenue",
    "revenue_growth",
    "revenue_by_country",
    "top_10_products",
    "repeat_customer_rate",
    "new_customers",
    "customer_lifetime_revenue",
)


@dataclass(frozen=True)
class ColumnMap:
    """Column names produced by the upstream ingestion process."""

    invoice: str = "invoice_no"
    stock_code: str = "stock_code"
    description: str = "description"
    quantity: str = "quantity"
    unit_price: str = "unit_price"
    invoice_date: str = "invoice_date"
    customer_id: str = "customer_id"
    country: str = "country"
    line_amount: str | None = "transaction_value"
    transaction_type: str | None = None
    cancellation_flag: str | None = "is_cancelled"
    return_flag: str | None = "is_return"


# Credit notes (cancelled invoices with negative quantity) reduce recognised
# revenue. They are NOT counted as confirmed customer returns, so the Return
# Rate logic is unaffected by this setting.
CANCELLATIONS_REDUCE_REVENUE = True


# These descriptions indicate operational stock corrections rather than
# confirmed customer returns. Keep this list aligned with reviewed source data.
OPERATIONAL_ADJUSTMENT_PATTERN = re.compile(
    r"incorrectly put back into stock"
    r"|damages?"
    r"|samples?"
    r"|unsaleable"
    r"|destroyed"
    r"|stock check"
    r"|oopsy?"
    r"|adjustment"
    r"|wet pallet"
    r"|wrongly coded"
    r"|missing"
    r"|lost"
    r"|crushed"
    r"|smashed"
    r"|damaged",
    flags=re.IGNORECASE,
)

# Fallback list used only when the upstream non-product flag is unavailable.
KNOWN_NON_PRODUCT_CODES = {
    "M",
    "DOT",
    "POST",
    "BANK CHARGES",
    "AMAZONFEE",
    "CRUK",
    "D",
    "C2",
    "PADS",
    "S",
    "DCGS",
}


def _column(
    df: pd.DataFrame,
    requested: str | None,
    candidates: tuple[str, ...],
    *,
    required: bool = True,
) -> str | None:
    """Resolve a column name, ignoring case and surrounding whitespace."""

    columns = {
        str(column).strip().lower(): column
        for column in df.columns
    }

    if requested:
        if requested in df.columns:
            return requested

        found = columns.get(requested.strip().lower())

        if found is not None:
            return found

    for candidate in candidates:
        found = columns.get(candidate.strip().lower())

        if found is not None:
            return found

    if required:
        raise KPIDataError(
            f"Required column not found. Expected one of: {candidates}"
        )

    return None


def _truthy(series: pd.Series) -> pd.Series:
    """Convert common boolean representations into a boolean Series."""

    if pd.api.types.is_bool_dtype(series):
        return series.fillna(False)

    values = series.astype("string").str.strip().str.lower()

    return values.isin(
        {
            "true",
            "1",
            "yes",
            "y",
            "cancelled",
            "canceled",
            "return",
            "returned",
            "refund",
            "refunded",
        }
    ).fillna(False)


def _status_flag(
    series: pd.Series,
    labels: set[str],
) -> pd.Series:
    """Match normalised transaction status labels."""

    values = series.astype("string").str.strip().str.lower()

    return values.isin(labels).fillna(False)


def load_processed_data(
    path: str | Path | None = None,
    *,
    config: Mapping[str, Any] | Any | None = None,
) -> pd.DataFrame:
    """Load processed Parquet, CSV, TSV or Excel data."""

    selected = path

    if selected is None and config is not None:
        if isinstance(config, Mapping):
            selected = config.get(
                "PROCESSED_DATA_PATH",
                config.get("processed_data_path"),
            )
        else:
            selected = getattr(
                config,
                "PROCESSED_DATA_PATH",
                getattr(config, "processed_data_path", None),
            )

    if selected is None:
        raise KPIDataError(
            "No processed-data path supplied. "
            "Pass the processed CSV path from config.py."
        )

    file_path = Path(selected)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Processed data file not found: {file_path}"
        )

    suffix = file_path.suffix.lower()

    if suffix in {".parquet", ".pq"}:
        df = pd.read_parquet(file_path)

    elif suffix == ".csv":
        df = pd.read_csv(file_path, encoding="utf-8-sig")

    elif suffix == ".tsv":
        df = pd.read_csv(
            file_path,
            sep="\t",
            encoding="utf-8-sig",
        )

    elif suffix in {".xlsx", ".xls"}:
        df = pd.read_excel(file_path)

    else:
        raise KPIDataError(
            f"Unsupported file format: {suffix}"
        )

    if df.empty:
        raise KPIDataError("The processed dataset is empty.")

    return df


def prepare_analytical_data(
    df: pd.DataFrame,
    columns: ColumnMap | None = None,
) -> pd.DataFrame:
    """Validate processed fields and prepare reusable KPI calculations.

    Negative quantity alone is not sufficient to establish a customer return.
    An upstream return flag or transaction status is required.

    Credit notes (cancelled invoices with negative quantity) are deducted
    from recognised revenue but are not treated as confirmed customer returns.

    Known operational adjustment descriptions are excluded from return
    deductions. They are not treated as customer refunds.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("df must be a pandas DataFrame.")

    if df.empty:
        raise KPIDataError(
            "Cannot calculate KPIs from an empty dataset."
        )

    c = columns or ColumnMap()

    invoice_col = _column(
        df,
        c.invoice,
        ("Invoice", "InvoiceNo", "Invoice Number", "invoice"),
    )

    quantity_col = _column(
        df,
        c.quantity,
        ("Quantity", "Qty"),
    )

    price_col = _column(
        df,
        c.unit_price,
        ("Price", "UnitPrice", "Unit Price"),
    )

    date_col = _column(
        df,
        c.invoice_date,
        ("InvoiceDate", "Invoice Date", "Date"),
    )

    amount_col = _column(
        df,
        c.line_amount,
        ("LineAmount", "Line Amount", "Revenue", "SalesAmount"),
        required=False,
    )

    status_col = _column(
        df,
        c.transaction_type,
        (
            "transaction_type",
            "transaction_status",
            "Transaction Type",
            "TransactionClass",
        ),
        required=False,
    )

    cancelled_col = _column(
        df,
        c.cancellation_flag,
        ("is_cancelled", "cancelled", "is_cancellation"),
        required=False,
    )

    returned_col = _column(
        df,
        c.return_flag,
        ("is_return", "returned", "is_returned"),
        required=False,
    )

    prepared = df.copy()

    quantity = pd.to_numeric(
        prepared[quantity_col],
        errors="coerce",
    )

    price = pd.to_numeric(
        prepared[price_col],
        errors="coerce",
    )

    if amount_col:
        line_amount = pd.to_numeric(
            prepared[amount_col],
            errors="coerce",
        )
    else:
        line_amount = quantity * price

    if line_amount.isna().any():
        raise KPIDataError(
            f"{int(line_amount.isna().sum())} transaction lines "
            "have no valid numeric amount."
        )

    if quantity.isna().any():
        raise KPIDataError(
            f"{int(quantity.isna().sum())} transaction lines "
            "have invalid quantities."
        )

    invoices = (
        prepared[invoice_col]
        .astype("string")
        .str.strip()
    )

    dates = pd.to_datetime(
        prepared[date_col],
        errors="coerce",
    )

    if dates.isna().any():
        raise KPIDataError(
            f"{int(dates.isna().sum())} transaction lines "
            "have invalid or missing invoice dates."
        )

    # ---------------------------------------------------------
    # 1. Identify cancelled invoices
    # ---------------------------------------------------------

    cancelled = invoices.str.upper().str.startswith(
        "C",
        na=False,
    )

    if cancelled_col:
        cancelled |= _truthy(prepared[cancelled_col])

    if status_col:
        cancelled |= _status_flag(
            prepared[status_col],
            {
                "cancelled",
                "canceled",
                "cancellation",
                "void",
            },
        )

    # ---------------------------------------------------------
    # 2. Identify candidate customer returns
    # ---------------------------------------------------------

    candidate_return = pd.Series(
        False,
        index=prepared.index,
    )

    if returned_col:
        candidate_return |= _truthy(
            prepared[returned_col]
        )

    if status_col:
        candidate_return |= _status_flag(
            prepared[status_col],
            {
                "return",
                "returned",
                "refund",
                "refunded",
                "credit",
            },
        )

    # ---------------------------------------------------------
    # 3. Exclude known operational adjustments and identify
    #    explicitly classified non-return negative transactions
    # ---------------------------------------------------------

    description_col = _column(
        prepared,
        c.description,
        ("Description", "ProductDescription"),
        required=False,
    )

    if description_col:
        descriptions = (
            prepared[description_col]
            .astype("string")
            .fillna("")
        )

        operational_adjustment = descriptions.str.contains(
            OPERATIONAL_ADJUSTMENT_PATTERN,
            na=False,
        )
    else:
        operational_adjustment = pd.Series(
            False,
            index=prepared.index,
        )

    # The ingestion process may explicitly classify negative quantities
    # that are NOT confirmed customer returns. These labels must not be
    # promoted to returns simply because quantity is negative.
    classified_non_return_negative = pd.Series(
        False,
        index=prepared.index,
    )

    if status_col:
        classified_non_return_negative = _status_flag(
            prepared[status_col],
            {
                "unlinked_negative",
                "other_negative",
                "operational_adjustment",
                "stock_adjustment",
                "inventory_adjustment",
                "non_customer_return",
            },
        )

    # A confirmed customer return needs evidence: an upstream return
    # classification, a non-zero monetary amount and an identified customer.
    # Zero-priced, customer-less negative lines are stock adjustments.
    customer_src = _column(
        prepared,
        c.customer_id,
        ("Customer ID", "CustomerID", "Customer Id"),
        required=False,
    )

    if customer_src:
        customer_values = prepared[customer_src].astype("string").str.strip()
        has_customer = (
            customer_values.notna()
            & customer_values.ne("")
        ).fillna(False)
    else:
        has_customer = pd.Series(False, index=prepared.index)

    has_value = line_amount != 0

    actual_return = (
        candidate_return
        & ~cancelled
        & ~operational_adjustment
        & has_value
        & has_customer
    )

    # Flagged upstream as returns, but lacking monetary or customer evidence.
    unverified_return = (
        candidate_return
        & ~cancelled
        & ~actual_return
    )

    # Credit notes: cancelled invoice lines with negative quantity.
    # Disjoint from actual_return because actual_return requires ~cancelled.
    credit_note = cancelled & (quantity < 0)

    # Fail only when a negative, non-cancelled line has neither a
    # customer-return classification nor a recognised non-return status.
    # This allows the revised ingestion output (for example,
    # transaction_type='unlinked_negative') to flow through safely.
    unclassified_negative = (
        (quantity < 0)
        & ~cancelled
        & ~candidate_return
        & ~classified_non_return_negative
    )

    if unclassified_negative.any():
        examples = (
            prepared.loc[unclassified_negative, invoice_col]
            .astype("string")
            .head(5)
            .tolist()
        )
        raise KPIDataError(
            f"{int(unclassified_negative.sum())} negative-quantity "
            "non-cancelled lines lack an explicit transaction "
            "classification. Classify them as customer returns or "
            "as a recognised non-return category in the ingestion "
            f"process. Example invoice numbers: {examples}"
        )

    # ---------------------------------------------------------
    # 4. Identify completed sales
    # ---------------------------------------------------------

    is_sale_line = (
        (quantity > 0)
        & ~cancelled
        & ~actual_return
    )

    valid_invoice = (
        is_sale_line
        .groupby(invoices, dropna=False)
        .transform("any")
    )

    # ---------------------------------------------------------
    # 5. Prepare internal analytical columns
    # ---------------------------------------------------------

    prepared["_kpi_invoice"] = invoices
    prepared["_kpi_quantity"] = quantity
    prepared["_kpi_line_amount"] = line_amount
    prepared["_kpi_date"] = dates
    prepared["_kpi_cancelled"] = cancelled
    prepared["_kpi_is_credit_note"] = credit_note
    prepared["_kpi_is_return"] = actual_return
    prepared["_kpi_is_unverified_return"] = unverified_return
    prepared["_kpi_is_operational_adjustment"] = (
        operational_adjustment
    )
    prepared["_kpi_is_unlinked_negative"] = (
        (quantity < 0)
        & ~cancelled
        & ~actual_return
    )
    prepared["_kpi_is_sale_line"] = is_sale_line
    prepared["_kpi_valid_order_line"] = (
        is_sale_line & valid_invoice
    )

    # ---------------------------------------------------------
    # 6. Calculate recognised revenue
    # ---------------------------------------------------------

    prepared["_kpi_recognized_revenue"] = 0.0

    # Positive completed sales contribute positive revenue.
    prepared.loc[
        is_sale_line,
        "_kpi_recognized_revenue",
    ] = line_amount.loc[is_sale_line]

    # Confirmed return lines reduce recognised revenue.
    # Absolute value handles either positive or negative source amounts.
    prepared.loc[
        actual_return,
        "_kpi_recognized_revenue",
    ] = -line_amount.loc[actual_return].abs()

    # Credit notes reduce recognised revenue. They are not confirmed
    # customer returns and do not feed the Return Rate.
    if CANCELLATIONS_REDUCE_REVENUE:
        prepared.loc[
            credit_note,
            "_kpi_recognized_revenue",
        ] = -line_amount.loc[credit_note].abs()

    # ---------------------------------------------------------
    # 7. Resolve customer, country and product columns
    # ---------------------------------------------------------

    optional_columns = [
        (
            c.customer_id,
            ("Customer ID", "CustomerID", "Customer Id"),
            "_kpi_customer",
        ),
        (
            c.country,
            ("Country",),
            "_kpi_country",
        ),
        (
            c.stock_code,
            ("StockCode", "Stock Code", "ProductCode"),
            "_kpi_stock",
        ),
        (
            c.description,
            ("Description", "ProductDescription"),
            "_kpi_description",
        ),
    ]

    for requested, candidates, internal_name in optional_columns:
        source_col = _column(
            prepared,
            requested,
            candidates,
            required=False,
        )

        if source_col:
            prepared[internal_name] = prepared[source_col]
        else:
            prepared[internal_name] = pd.NA

    # Keep the upstream non-product classification, if available.
    non_product_col = _column(
        prepared,
        None,
        (
            "is_non_product_code",
            "non_product_code",
            "is_non_product",
        ),
        required=False,
    )

    if non_product_col:
        prepared["_kpi_non_product"] = _truthy(
            prepared[non_product_col]
        )
    else:
        stock_codes = (
            prepared["_kpi_stock"]
            .astype("string")
            .str.strip()
            .str.upper()
        )

        prepared["_kpi_non_product"] = stock_codes.isin(
            KNOWN_NON_PRODUCT_CODES
        ).fillna(False)

    # Identify original sales invoice linkage when available.
    original_invoice_col = _column(
        prepared,
        None,
        (
            "OriginalInvoice",
            "original_invoice",
            "Original Invoice",
        ),
        required=False,
    )

    if original_invoice_col:
        prepared["_kpi_original_invoice"] = (
            prepared[original_invoice_col]
            .astype("string")
            .str.strip()
        )
    else:
        prepared["_kpi_original_invoice"] = pd.NA

    prepared.attrs["kpi_column_map"] = c

    return prepared


def _prepared(df: pd.DataFrame) -> pd.DataFrame:
    """Prepare data if it has not already been prepared."""

    required = {
        "_kpi_invoice",
        "_kpi_line_amount",
        "_kpi_recognized_revenue",
        "_kpi_is_sale_line",
        "_kpi_is_return",
        "_kpi_is_credit_note",
        "_kpi_is_unverified_return",
    }

    if required.issubset(df.columns):
        return df

    return prepare_analytical_data(df)


def _meta(
    name: str,
    value: Any,
    unit: str,
    period: Any,
    definition: str,
) -> dict[str, Any]:
    """Build the common metadata structure for a KPI."""

    return {
        "name": name,
        "value": value,
        "unit": unit,
        "period": period,
        "definition": definition,
    }


def _period_label(
    df: pd.DataFrame,
) -> str | None:
    """Return the date range represented by the dataset."""

    if "_kpi_date" not in df or df.empty:
        return None

    dates = df["_kpi_date"]

    return (
        f"{dates.min():%Y-%m-%d} "
        f"to {dates.max():%Y-%m-%d}"
    )


def _identifier(value: Any) -> str:
    """Format integral numeric identifiers without decimal suffixes."""

    if isinstance(value, float) and value.is_integer():
        return str(int(value))

    return str(value)


# =============================================================
# KPI 1: Net Revenue
# =============================================================

def calculate_net_revenue(
    df: pd.DataFrame,
) -> float:
    """Completed sales less credit notes and confirmed customer returns."""

    d = _prepared(df)

    return float(
        d["_kpi_recognized_revenue"].sum()
    )


# =============================================================
# KPI 2: Gross Sales
# =============================================================

def calculate_gross_sales(
    df: pd.DataFrame,
) -> float:
    """Completed positive sales before credit note and return deductions."""

    d = _prepared(df)

    return float(
        d.loc[
            d["_kpi_is_sale_line"],
            "_kpi_line_amount",
        ].sum()
    )


# =============================================================
# KPI 3: Total Orders
# =============================================================

def calculate_total_orders(
    df: pd.DataFrame,
) -> int:
    """Distinct invoices containing at least one completed sale line."""

    d = _prepared(df)

    return int(
        d.loc[
            d["_kpi_valid_order_line"],
            "_kpi_invoice",
        ].nunique()
    )


# =============================================================
# KPI 4: Total Customers
# =============================================================

def calculate_total_customers(
    df: pd.DataFrame,
) -> int:
    """Distinct identified customers with completed sales."""

    d = _prepared(df)

    customers = d.loc[
        d["_kpi_valid_order_line"]
        & d["_kpi_customer"].notna(),
        "_kpi_customer",
    ]

    return int(customers.nunique())


# =============================================================
# KPI 5: Average Order Value
# =============================================================

def calculate_average_order_value(
    df: pd.DataFrame,
) -> float | None:
    """Net revenue divided by completed sales orders."""

    d = _prepared(df)

    orders = calculate_total_orders(d)

    if orders == 0:
        return None

    return calculate_net_revenue(d) / orders


# =============================================================
# KPI 6: Return Rate
# =============================================================

def calculate_return_rate(
    df: pd.DataFrame,
) -> dict[str, Any]:
    """Calculate order-based return rate when original-order linkage exists.

    Formula:
        Returned original sales invoices
        / Completed sales invoices * 100

    A return invoice cannot safely be assumed to be the original sales
    invoice. If the dataset has no OriginalInvoice linkage, the KPI
    is returned as unavailable rather than incorrectly reporting zero.

    Credit notes are deducted from Net Revenue but are not used here,
    because they carry no confirmed link to an original invoice.
    """

    d = _prepared(df)

    completed_orders = set(
        d.loc[
            d["_kpi_valid_order_line"],
            "_kpi_invoice",
        ].dropna()
    )

    denominator = len(completed_orders)

    return_rows = d.loc[
        d["_kpi_is_return"]
    ]

    linkage = return_rows[
        "_kpi_original_invoice"
    ].dropna()

    if linkage.empty:
        return {
            "value": None,
            "unit": "percent",
            "returned_orders": None,
            "completed_orders": denominator,
            "status": "unavailable",
            "reason": (
                "The dataset does not contain original sales invoice "
                "linkage for confirmed return records. A reliable "
                "order-based return rate cannot be calculated."
            ),
            "definition": (
                "Distinct completed sales invoices with a linked "
                "customer return / distinct completed sales invoices "
                "* 100."
            ),
        }

    returned_orders = set(
        linkage.astype("string").str.strip()
    )

    # Normalise both sets to strings for comparison.
    completed_orders_normalised = {
        str(invoice).strip()
        for invoice in completed_orders
    }

    numerator = len(
        completed_orders_normalised.intersection(
            returned_orders
        )
    )

    rate = (
        numerator / denominator * 100.0
        if denominator
        else None
    )

    return {
        "value": rate,
        "unit": "percent",
        "returned_orders": numerator,
        "completed_orders": denominator,
        "status": "available",
        "reason": None,
        "definition": (
            "Distinct completed sales invoices with a linked "
            "customer return / distinct completed sales invoices "
            "* 100."
        ),
    }


# =============================================================
# KPI 7: Monthly Revenue
# =============================================================

def calculate_monthly_revenue(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Aggregate net revenue by calendar month."""

    d = _prepared(df)

    monthly = (
        d.assign(
            _period=d["_kpi_date"].dt.to_period("M")
        )
        .groupby("_period", sort=True)[
            "_kpi_recognized_revenue"
        ]
        .sum()
    )

    return [
        {
            "period": str(period),
            "value": float(value),
            "unit": "currency",
        }
        for period, value in monthly.items()
    ]


# =============================================================
# KPI 8: Revenue Growth
# =============================================================

def calculate_revenue_growth(
    monthly_revenue: list[dict[str, Any]] | pd.Series,
    latest_transaction_date: pd.Timestamp | None = None,
) -> dict[str, Any]:
    """Calculate month-on-month revenue growth.

    If the latest transaction month is incomplete, it is excluded
    from the comparison. The calculation then uses the two latest
    complete months available.
    """

    if isinstance(monthly_revenue, pd.Series):
        pairs = [
            (str(key), float(value))
            for key, value in monthly_revenue.items()
        ]
    else:
        pairs = [
            (
                str(item["period"]),
                float(item["value"]),
            )
            for item in monthly_revenue
        ]

    pairs.sort(key=lambda item: item[0])

    if latest_transaction_date is not None:
        latest_date = pd.Timestamp(latest_transaction_date)

        last_month = latest_date.to_period("M")

        month_end = last_month.end_time.normalize()

        # If the final transaction date is before month-end,
        # treat the latest month as incomplete.
        if latest_date.normalize() < month_end:
            pairs = [
                item
                for item in pairs
                if item[0] != str(last_month)
            ]

    if len(pairs) < 2:
        return {
            "value": None,
            "unit": "percent",
            "current_period": pairs[-1][0] if pairs else None,
            "previous_period": None,
            "current_revenue": pairs[-1][1] if pairs else None,
            "previous_revenue": None,
            "status": "unavailable",
            "definition": (
                "((Current complete month revenue - previous "
                "complete month revenue) / previous complete "
                "month revenue) * 100."
            ),
        }

    previous_period, previous_revenue = pairs[-2]
    current_period, current_revenue = pairs[-1]

    growth = (
        (current_revenue - previous_revenue)
        / previous_revenue
        * 100.0
        if previous_revenue != 0
        else None
    )

    return {
        "value": growth,
        "unit": "percent",
        "current_period": current_period,
        "previous_period": previous_period,
        "current_revenue": current_revenue,
        "previous_revenue": previous_revenue,
        "status": (
            "available" if growth is not None else "unavailable"
        ),
        "definition": (
            "((Current complete month revenue - previous "
            "complete month revenue) / previous complete "
            "month revenue) * 100."
        ),
    }


# =============================================================
# KPI 9: Revenue by Country
# =============================================================

def calculate_revenue_by_country(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Aggregate recognised net revenue by country."""

    d = _prepared(df)

    country = (
        d["_kpi_country"]
        .astype("string")
        .str.strip()
        .replace("", pd.NA)
        .fillna("Unknown")
    )

    grouped = (
        d.assign(_country=country)
        .groupby("_country")[
            "_kpi_recognized_revenue"
        ]
        .sum()
        .sort_values(
            ascending=False,
            kind="stable",
        )
    )

    return [
        {
            "country": str(name),
            "value": float(value),
            "unit": "currency",
        }
        for name, value in grouped.items()
    ]


# =============================================================
# KPI 10: Top 10 Products
# =============================================================

def calculate_top_10_products(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Rank actual products by recognised net revenue.

    Non-product codes, postage, manual charges and operational
    codes flagged upstream are excluded.
    """

    d = _prepared(df)

    products = d.loc[
        ~d["_kpi_non_product"]
    ].copy()

    products = products.loc[
        products["_kpi_stock"].notna()
    ]

    products["_product"] = (
        products["_kpi_stock"]
        .astype("string")
        .str.strip()
    )

    products["_description"] = (
        products["_kpi_description"]
        .astype("string")
        .str.strip()
    )

    revenue = (
        products.groupby("_product")[
            "_kpi_recognized_revenue"
        ]
        .sum()
        .sort_values(
            ascending=False,
            kind="stable",
        )
        .head(10)
    )

    descriptions = (
        products.groupby("_product")[
            "_description"
        ]
        .agg(
            lambda values: next(
                (
                    str(value)
                    for value in values.dropna()
                    if str(value).strip()
                ),
                "Unknown description",
            )
        )
    )

    return [
        {
            "stock_code": str(stock_code),
            "description": descriptions.get(
                stock_code,
                "Unknown description",
            ),
            "value": float(value),
            "unit": "currency",
        }
        for stock_code, value in revenue.items()
    ]


# =============================================================
# KPI 11: Repeat Customer Rate
# =============================================================

def calculate_repeat_customer_rate(
    df: pd.DataFrame,
) -> dict[str, Any]:
    """Percentage of identified purchasing customers with multiple orders."""

    d = _prepared(df)

    sales = d.loc[
        d["_kpi_valid_order_line"]
        & d["_kpi_customer"].notna(),
        [
            "_kpi_customer",
            "_kpi_invoice",
        ],
    ].drop_duplicates()

    order_counts = (
        sales.groupby("_kpi_customer")[
            "_kpi_invoice"
        ].nunique()
    )

    total_customers = int(order_counts.size)

    repeat_customers = int(
        (order_counts > 1).sum()
    )

    rate = (
        repeat_customers / total_customers * 100.0
        if total_customers
        else None
    )

    return {
        "value": rate,
        "unit": "percent",
        "repeat_customers": repeat_customers,
        "identified_purchasing_customers": total_customers,
        "definition": (
            "Customers with more than one distinct completed "
            "sales invoice / identified purchasing customers * 100."
        ),
    }


# =============================================================
# KPI 12: New Customers
# =============================================================

def calculate_new_customers(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Count first observed completed purchases by month."""

    d = _prepared(df)

    sales = d.loc[
        d["_kpi_valid_order_line"]
        & d["_kpi_customer"].notna(),
        [
            "_kpi_customer",
            "_kpi_date",
        ],
    ]

    first_purchase = (
        sales.groupby("_kpi_customer")[
            "_kpi_date"
        ]
        .min()
        .rename("first_date")
        .reset_index()
    )

    first_purchase["period"] = (
        first_purchase["first_date"]
        .dt.to_period("M")
        .astype(str)
    )

    counts = (
        first_purchase.groupby("period")
        .size()
        .sort_index()
    )

    return [
        {
            "period": str(period),
            "value": int(count),
            "unit": "customers",
        }
        for period, count in counts.items()
    ]


# =============================================================
# KPI 13: Customer Lifetime Revenue
# =============================================================

def calculate_customer_lifetime_revenue(
    df: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Sum recognised net revenue by identified customer."""

    d = _prepared(df)

    customer_revenue = (
        d.loc[d["_kpi_customer"].notna()]
        .groupby("_kpi_customer")[
            "_kpi_recognized_revenue"
        ]
        .sum()
        .sort_values(
            ascending=False,
            kind="stable",
        )
    )

    return [
        {
            "customer_id": _identifier(customer_id),
            "value": float(value),
            "unit": "currency",
        }
        for customer_id, value in customer_revenue.items()
    ]


# =============================================================
# Revenue Reconciliation
# =============================================================

def calculate_revenue_reconciliation(
    df: pd.DataFrame,
) -> dict[str, Any]:
    """Reconcile Gross Sales to Net Revenue.

    Gross Sales + credit notes + confirmed returns should equal Net Revenue.
    Deductions are reported as negative values. A non-zero ``difference``
    indicates a logic error.
    """

    d = _prepared(df)

    gross_sales = calculate_gross_sales(d)
    net_revenue = calculate_net_revenue(d)

    credit_notes = float(
        d.loc[
            d["_kpi_is_credit_note"],
            "_kpi_recognized_revenue",
        ].sum()
    )

    confirmed_returns = float(
        d.loc[
            d["_kpi_is_return"],
            "_kpi_recognized_revenue",
        ].sum()
    )

    return {
        "gross_sales": gross_sales,
        "credit_notes": credit_notes,
        "credit_note_lines": int(d["_kpi_is_credit_note"].sum()),
        "confirmed_returns": confirmed_returns,
        "confirmed_return_lines": int(d["_kpi_is_return"].sum()),
        "unverified_return_lines": int(
            d["_kpi_is_unverified_return"].sum()
        ),
        "unlinked_negative_lines": int(
            d["_kpi_is_unlinked_negative"].sum()
        ),
        "net_revenue": net_revenue,
        "difference": round(
            gross_sales + credit_notes + confirmed_returns - net_revenue,
            6,
        ),
    }


# =============================================================
# Calculate All 13 KPIs
# =============================================================

def calculate_all_kpis(
    df: pd.DataFrame | None = None,
    *,
    processed_data_path: str | Path | None = None,
    config: Mapping[str, Any] | Any | None = None,
    columns: ColumnMap | None = None,
) -> dict[str, Any]:
    """Calculate all 13 KPIs and return the reporting structure."""

    raw = (
        df
        if df is not None
        else load_processed_data(
            processed_data_path,
            config=config,
        )
    )

    prepared = prepare_analytical_data(
        raw,
        columns=columns,
    )

    reporting_period = _period_label(prepared)

    monthly = calculate_monthly_revenue(prepared)

    latest_date = prepared["_kpi_date"].max()

    growth = calculate_revenue_growth(
        monthly,
        latest_transaction_date=latest_date,
    )

    net_revenue = calculate_net_revenue(prepared)
    gross_sales = calculate_gross_sales(prepared)
    total_orders = calculate_total_orders(prepared)
    total_customers = calculate_total_customers(prepared)

    average_order_value = (
        net_revenue / total_orders
        if total_orders
        else None
    )

    returns = calculate_return_rate(prepared)

    repeat = calculate_repeat_customer_rate(prepared)

    revenue_by_country = calculate_revenue_by_country(
        prepared
    )

    top_products = calculate_top_10_products(
        prepared
    )

    new_customers = calculate_new_customers(
        prepared
    )

    lifetime_revenue = calculate_customer_lifetime_revenue(
        prepared
    )

    reconciliation = calculate_revenue_reconciliation(
        prepared
    )

    definitions = {
        "net_revenue": (
            net_revenue,
            "currency",
            (
                "Completed positive sales line amounts less credit "
                "notes (cancelled invoices with negative quantity) "
                "and explicitly classified customer return amounts."
            ),
        ),
        "gross_sales": (
            gross_sales,
            "currency",
            (
                "Completed positive sales line amounts before "
                "credit note and customer return deductions; "
                "cancelled invoices excluded."
            ),
        ),
        "total_orders": (
            total_orders,
            "orders",
            (
                "Distinct invoices containing at least one "
                "completed positive sales line."
            ),
        ),
        "total_customers": (
            total_customers,
            "customers",
            (
                "Distinct identified customers with at least "
                "one completed positive sales line."
            ),
        ),
        "average_order_value": (
            average_order_value,
            "currency/order",
            (
                "Net revenue divided by distinct completed "
                "sales invoices."
            ),
        ),
        "return_rate": (
            returns["value"],
            "percent",
            returns["definition"],
        ),
        "monthly_revenue": (
            monthly,
            "currency",
            "Recognised net revenue grouped by calendar year-month.",
        ),
        "revenue_growth": (
            growth["value"],
            "percent",
            growth["definition"],
        ),
        "revenue_by_country": (
            revenue_by_country,
            "currency",
            (
                "Recognised net revenue grouped by country; "
                "missing country shown as Unknown."
            ),
        ),
        "top_10_products": (
            top_products,
            "currency",
            (
                "Recognised net revenue grouped by actual "
                "product stock code; non-product codes excluded."
            ),
        ),
        "repeat_customer_rate": (
            repeat["value"],
            "percent",
            repeat["definition"],
        ),
        "new_customers": (
            new_customers,
            "customers",
            (
                "First observed completed purchase month in "
                "the available dataset history."
            ),
        ),
        "customer_lifetime_revenue": (
            lifetime_revenue,
            "currency",
            (
                "Cumulative recognised net revenue by identified "
                "customer over the available observation period."
            ),
        ),
    }

    current = {
        name: _meta(
            name.replace("_", " ").title(),
            value,
            unit,
            reporting_period,
            definition,
        )
        for name, (value, unit, definition) in definitions.items()
    }

    # Provide structured dimensions to the commentary module.
    current["monthly_revenue"]["value"] = monthly
    current["monthly_revenue"]["history"] = monthly

    current["revenue_by_country"]["value"] = {
        item["country"]: item["value"]
        for item in revenue_by_country
    }

    current["top_10_products"]["value"] = [
        {
            "product": (
                item["description"]
                if item["description"] != "Unknown description"
                else item["stock_code"]
            ),
            "revenue": item["value"],
            "stock_code": item["stock_code"],
        }
        for item in top_products
    ]

    current["return_rate"].update(
        {
            "returned_orders": returns["returned_orders"],
            "completed_orders": returns["completed_orders"],
            "status": returns["status"],
            "reason": returns["reason"],
        }
    )

    current["repeat_customer_rate"].update(
        {
            "repeat_customers": repeat["repeat_customers"],
            "identified_purchasing_customers": (
                repeat["identified_purchasing_customers"]
            ),
        }
    )

    current["revenue_growth"].update(
        {
            key: growth.get(key)
            for key in (
                "current_period",
                "previous_period",
                "current_revenue",
                "previous_revenue",
                "status",
            )
        }
    )

    # Previous-period values support the executive commentary module.
    previous = {}

    if growth.get("previous_period"):
        previous_label = growth["previous_period"]

        prior_rows = prepared.loc[
            prepared["_kpi_date"].dt.to_period("M").astype(str)
            == previous_label
        ]

        prior_sales = prior_rows.loc[
            prior_rows["_kpi_is_sale_line"]
        ]

        prior_orders = int(
            prior_sales["_kpi_invoice"].nunique()
        )

        prior_net = float(
            prior_rows["_kpi_recognized_revenue"].sum()
        )

        prior_gross = float(
            prior_sales["_kpi_line_amount"].sum()
        )

        previous = {
            "net_revenue": prior_net,
            "gross_sales": prior_gross,
            "total_orders": prior_orders,
            "average_order_value": (
                prior_net / prior_orders
                if prior_orders
                else None
            ),
        }

    result = {
        "reporting_period": reporting_period,
        "previous_period": growth.get("previous_period"),
        "current": current,
        "previous": previous,
    }

    # Keep flat KPI keys for report and Power BI consumers.
    result.update(current)

    result["reconciliation"] = reconciliation

    result["assumptions"] = [
        (
            "Negative quantity alone does not establish a "
            "customer return."
        ),
        (
            "Invoice identifiers beginning with C and explicit "
            "cancellation flags/statuses are treated as cancellations "
            "and are excluded from Gross Sales."
        ),
        (
            "Cancelled invoice lines with negative quantity are credit "
            "notes and are deducted from Net Revenue; they are not "
            "counted as confirmed customer returns."
            if CANCELLATIONS_REDUCE_REVENUE
            else "Credit notes are not deducted from Net Revenue."
        ),
        (
            "Known operational adjustment descriptions are excluded "
            "from customer return deductions."
        ),
        (
            "A confirmed customer return requires an upstream return "
            "classification, a non-zero amount and an identified "
            "customer; otherwise it is reported as an unverified return "
            "and has no revenue effect."
        ),
        (
            "Return Rate is unavailable when original sales invoice "
            "linkage is missing."
        ),
        (
            "Zero-price positive-quantity sales are retained with "
            "zero revenue."
        ),
        (
            "Customer-specific KPIs exclude missing Customer IDs; "
            "revenue KPIs retain eligible transactions."
        ),
        (
            "New customers are first observed customers in the "
            "available dataset history, not necessarily first-ever "
            "customers."
        ),
        (
            "Revenue growth compares the two latest complete months "
            "when the latest transaction month is incomplete."
        ),
        (
            "Top 10 Products excludes rows flagged as non-product "
            "codes by the ingestion process."
        ),
    ]

    return result


# =============================================================
# Save KPI Results to CSV
# =============================================================

def save_kpi_results(
    results: Mapping[str, Any],
    output_path: str | Path,
) -> Path:
    """Write one CSV row per KPI, JSON-encoding breakdowns."""

    if not isinstance(results, Mapping):
        raise TypeError(
            "results must be a mapping returned by calculate_all_kpis()."
        )

    current = results.get("current")

    if not isinstance(current, Mapping):
        raise KPIDataError(
            "KPI results must contain a 'current' mapping."
        )

    fieldnames = [
        "reporting_period",
        "kpi_key",
        "kpi_name",
        "value",
        "value_format",
        "unit",
        "period",
        "definition",
        "previous_value",
        "previous_period",
        "numerator",
        "denominator",
        "current_period",
        "current_revenue",
        "previous_revenue",
        "status",
        "reason",
    ]

    rows = []

    reporting_period = results.get("reporting_period")
    previous_period = results.get("previous_period")

    previous_values = results.get("previous", {})

    if not isinstance(previous_values, Mapping):
        previous_values = {}

    for key in KPI_NAMES:
        metric = current.get(key)

        if not isinstance(metric, Mapping):
            raise KPIDataError(
                f"KPI result {key!r} is missing or malformed."
            )

        value = metric.get("value")

        if key == "customer_lifetime_revenue":
            if not isinstance(value, list):
                raise KPIDataError(
                    "Customer lifetime revenue must contain a customer list."
                )

            customer_revenue = {}

            for item in value:
                if (
                    not isinstance(item, Mapping)
                    or item.get("customer_id") is None
                ):
                    raise KPIDataError(
                        "Customer lifetime revenue contains a malformed row."
                    )

                customer_id = str(item["customer_id"])

                if customer_id in customer_revenue:
                    raise KPIDataError(
                        f"Duplicate customer ID: {customer_id}"
                    )

                customer_revenue[customer_id] = item.get("value")

            value_format = "json_customer_id_to_revenue"

            value = json.dumps(
                customer_revenue,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )

        elif isinstance(value, (Mapping, list)):
            value_format = "json"

            value = json.dumps(
                value,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )

        else:
            value_format = "scalar"

        row = {
            "reporting_period": reporting_period,
            "kpi_key": key,
            "kpi_name": metric.get(
                "name",
                key.replace("_", " ").title(),
            ),
            "value": value,
            "value_format": value_format,
            "unit": metric.get("unit", ""),
            "period": metric.get("period", reporting_period),
            "definition": metric.get("definition", ""),
            "previous_value": previous_values.get(key, ""),
            "previous_period": previous_period or "",
            "numerator": "",
            "denominator": "",
            "current_period": "",
            "current_revenue": "",
            "previous_revenue": "",
            "status": metric.get("status", ""),
            "reason": metric.get("reason", ""),
        }

        if key == "return_rate":
            row["numerator"] = metric.get(
                "returned_orders",
                "",
            )

            row["denominator"] = metric.get(
                "completed_orders",
                "",
            )

        elif key == "repeat_customer_rate":
            row["numerator"] = metric.get(
                "repeat_customers",
                "",
            )

            row["denominator"] = metric.get(
                "identified_purchasing_customers",
                "",
            )

        elif key == "revenue_growth":
            for field in (
                "current_period",
                "current_revenue",
                "previous_revenue",
            ):
                row[field] = metric.get(field, "")

        rows.append(row)

    destination = Path(output_path).expanduser()

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = None

    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8-sig",
            newline="",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as output_file:

            temporary_path = Path(output_file.name)

            writer = csv.DictWriter(
                output_file,
                fieldnames=fieldnames,
                extrasaction="raise",
            )

            writer.writeheader()
            writer.writerows(rows)

        temporary_path.replace(destination)

    except Exception:
        if (
            temporary_path is not None
            and temporary_path.exists()
        ):
            temporary_path.unlink()

        raise

    return destination


# =============================================================
# Convert Existing KPI JSON to CSV
# =============================================================

def convert_kpi_json_to_csv(
    json_path: str | Path,
    csv_path: str | Path,
) -> Path:
    """Convert a saved KPI JSON result into the CSV output format."""

    source = Path(json_path).expanduser()

    if not source.is_file():
        raise FileNotFoundError(
            f"KPI JSON file not found: {source}"
        )

    with source.open(encoding="utf-8-sig") as input_file:
        results = json.load(input_file)

    if not isinstance(results, Mapping):
        raise KPIDataError(
            "KPI JSON must contain a result object."
        )

    return save_kpi_results(
        results,
        csv_path,
    )


# =============================================================
# Command-Line Entry Point
# =============================================================

def main(
    argv: list[str] | None = None,
) -> int:
    """Calculate KPIs and save the results to CSV."""

    project_root = Path(__file__).resolve().parents[1]

    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    import config as project_config

    cleaned_data_file = Path(
        project_config.CLEANED_DATA_FILE
    )

    default_output = Path(
        getattr(
            project_config,
            "KPI_OUTPUT_FILE",
            project_root / "data" / "processed" / "kpi_results.csv",
        )
    )

    parser = argparse.ArgumentParser(
        description=(
            "Calculate and save Online Retail II executive KPIs."
        )
    )

    input_group = parser.add_mutually_exclusive_group()

    input_group.add_argument(
        "--input",
        type=Path,
        default=cleaned_data_file,
        help="Processed transactions CSV.",
    )

    input_group.add_argument(
        "--json-input",
        type=Path,
        help="Convert an existing KPI JSON result instead.",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=default_output,
        help="KPI CSV output path.",
    )

    args = parser.parse_args(argv)

    if args.json_input:
        output_path = convert_kpi_json_to_csv(
            args.json_input,
            args.output,
        )

        print(
            f"Converted KPI JSON to CSV: {output_path}"
        )

    else:
        print("Loading processed transaction data...")

        results = calculate_all_kpis(
            processed_data_path=args.input
        )

        output_path = save_kpi_results(
            results,
            args.output,
        )

        rec = results["reconciliation"]

        print("\nKPI calculation completed.")
        print(f"Reporting period: {results['reporting_period']}")
        print(f"Gross Sales: {results['gross_sales']['value']:,.2f}")
        print(
            f"Credit notes: {rec['credit_notes']:,.2f} "
            f"({rec['credit_note_lines']:,} lines)"
        )
        print(
            f"Confirmed returns: {rec['confirmed_returns']:,.2f} "
            f"({rec['confirmed_return_lines']:,} lines)"
        )
        print(
            f"Unverified returns (no value/customer): "
            f"{rec['unverified_return_lines']:,} lines"
        )
        print(f"Net Revenue: {results['net_revenue']['value']:,.2f}")
        if rec["gross_sales"]:
            print(
                f"Credit-note rate: "
                f"{abs(rec['credit_notes']) / rec['gross_sales'] * 100:.2f}% "
                "of gross sales"
            )
        print(
            f"Reconciliation gap: {rec['difference']:,.2f} "
            "(should be 0.00)"
        )
        print(
            f"Unlinked negative lines (no revenue impact): "
            f"{rec['unlinked_negative_lines']:,}"
        )
        print(f"Total Orders: {results['total_orders']['value']:,}")
        print(f"Total Customers: {results['total_customers']['value']:,}")

        return_rate = results["return_rate"]["value"]

        if return_rate is None:
            print("Return Rate: N/A (original-order linkage unavailable)")
        else:
            print(f"Return Rate: {return_rate:.2f}%")

        growth = results["revenue_growth"]

        if growth["value"] is None:
            print("Revenue Growth: N/A")
        else:
            print(
                f"Revenue Growth: {growth['value']:.2f}% "
                f"({growth['previous_period']} -> "
                f"{growth['current_period']})"
            )

        print(f"\nSaved {len(KPI_NAMES)} KPIs to:")
        print(output_path)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())