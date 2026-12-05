"""Deterministic executive commentary from already-calculated KPI results.

Input contract (preferred)::

    {
      "dataset_period": "2009-12-01 to 2011-12-09",
      "reporting_period": "2011-11",
      "comparison_period": "2011-10",
      "previous_period": "2011-10",
      "current": {"net_revenue": 1200, "gross_sales": 1250, ...},
      "previous": {"net_revenue": 1100, "gross_sales": 1150, ...}
    }

KPI values may be scalars or objects with ``value``, ``current``,
``previous``, ``period``, ``unit``, ``history``, ``by_country`` or
``by_product`` fields. Flat mappings of KPI names to values are also accepted.
This module interprets supplied results; it never calculates underlying KPIs.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pandas as pd

KPI_ALIASES: dict[str, tuple[str, ...]] = {
    "net_revenue": ("net_revenue", "Net Revenue"),
    "gross_sales": ("gross_sales", "Gross Sales"),
    "total_orders": ("total_orders", "Total Orders", "orders"),
    "total_customers": ("total_customers", "Total Customers", "customers"),
    "average_order_value": ("average_order_value", "Average Order Value", "aov"),
    "return_rate": ("return_rate", "Return Rate"),
    "monthly_revenue": ("monthly_revenue", "Monthly Revenue"),
    "revenue_growth": ("revenue_growth", "Revenue Growth"),
    "revenue_by_country": ("revenue_by_country", "Revenue by Country"),
    "top_10_products": ("top_10_products", "Top 10 Products", "top_products"),
    "repeat_customer_rate": ("repeat_customer_rate", "Repeat Customer Rate"),
    "new_customers": ("new_customers", "New Customers"),
    "customer_lifetime_revenue": ("customer_lifetime_revenue", "Customer Lifetime Revenue"),
}

# Business-specific movement posture rules:
# - "generally_favourable": upward movement is typically positive; downward needs review
# - "potentially_unfavourable_up": upward movement warrants caution (e.g., return_rate)
# - "investigate_both": movement requires context (e.g., AOV alongside orders & revenue)
MOVEMENT_POSTURE: dict[str, str] = {
    "net_revenue": "generally_favourable",
    "gross_sales": "generally_favourable",
    "total_orders": "generally_favourable",
    "total_customers": "generally_favourable",
    "average_order_value": "investigate_both",
    "return_rate": "potentially_unfavourable_up",
    "monthly_revenue": "generally_favourable",
    "revenue_growth": "generally_favourable",
    "revenue_by_country": "generally_favourable",
    "top_10_products": "generally_favourable",
    "repeat_customer_rate": "generally_favourable",
    "new_customers": "generally_favourable",
    "customer_lifetime_revenue": "generally_favourable",
}

LOWER_IS_BETTER = {"return_rate"}
HIGHER_IS_BETTER = set(KPI_ALIASES) - LOWER_IS_BETTER
SIGNIFICANT_CHANGE_PCT = 10.0


def _norm_key(name: Any) -> str:
    return str(name).strip().lower().replace(" ", "_")


def _key(mapping: Mapping[str, Any], canonical: str) -> str | None:
    """Find a supplied key for a canonical KPI, ignoring case and spaces."""
    norm = {_norm_key(k): k for k in mapping}
    for alias in KPI_ALIASES[canonical]:
        found = norm.get(_norm_key(alias))
        if found is not None:
            return found
    return None


def _number(value: Any) -> float | None:
    """Return a finite numeric value, excluding booleans and missing values."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _fmt(value: Any, unit: str | None = None) -> str:
    n = _number(value)
    if n is None:
        return "unavailable"
    suffix = f" {unit}" if unit else ""
    if math.isfinite(n) and n.is_integer():
        return f"{n:,.0f}{suffix}"
    return f"{n:,.2f}{suffix}"


def _value(raw: Any) -> Any:
    return raw.get("value") if isinstance(raw, Mapping) and "value" in raw else raw


def classify_movement_assessment(kpi_name: str, direction: str) -> tuple[bool | None, str]:
    """Return ``(favorable_flag, assessment_label)`` using KPI-specific business rules."""
    if direction == "unchanged":
        return None, "unchanged"

    posture = MOVEMENT_POSTURE.get(kpi_name, "generally_favourable")

    if posture == "potentially_unfavourable_up":
        if direction == "increasing":
            return False, "potentially_unfavourable"
        return True, "generally_favourable"

    if posture == "investigate_both":
        return None, "requires_investigation"

    if direction == "increasing":
        return True, "generally_favourable"
    return False, "requires_investigation"


def _assessment_phrase(assessment: str) -> str:
    return {
        "generally_favourable": "generally favourable",
        "potentially_unfavourable": "potentially unfavourable",
        "requires_investigation": "requires context and investigation",
        "unchanged": "unchanged",
    }.get(assessment, "for review")


def receive_kpi_results(kpi_results: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and normalize KPI results while retaining original values.

    Keeps ``dataset_period``, ``reporting_period``, and ``comparison_period``
    distinct without inferring the reporting month from the dataset span when
    explicit comparison metadata is provided.
    """
    if not isinstance(kpi_results, Mapping):
        raise TypeError("kpi_results must be a mapping")
    current_source = kpi_results.get("current", kpi_results.get("kpis", kpi_results))
    previous_source = kpi_results.get("previous", {})
    if not isinstance(current_source, Mapping) or not isinstance(previous_source, Mapping):
        raise TypeError("current/kpis and previous KPI results must be mappings")

    current: dict[str, Any] = {}
    previous: dict[str, Any] = {}
    unrecognized: dict[str, Any] = {}

    for canonical in KPI_ALIASES:
        ck = _key(current_source, canonical)
        pk = _key(previous_source, canonical)
        if ck is not None:
            raw = current_source[ck]
            if isinstance(raw, Mapping) and "current" in raw:
                current[canonical] = raw["current"]
            else:
                current[canonical] = raw
            if isinstance(raw, Mapping) and "previous" in raw and canonical not in previous:
                previous[canonical] = raw["previous"]
        if pk is not None:
            previous[canonical] = previous_source[pk]

    known = {_norm_key(alias) for aliases in KPI_ALIASES.values() for alias in aliases}
    for k, v in current_source.items():
        if _norm_key(k) not in known:
            unrecognized[k] = v

    raw_period = kpi_results.get("reporting_period", kpi_results.get("period"))
    comparison_period = kpi_results.get("comparison_period") or kpi_results.get("previous_period")
    dataset_period = kpi_results.get("dataset_period")

    rg = current.get("revenue_growth")
    rg_current_period = rg.get("current_period") if isinstance(rg, Mapping) else None
    rg_previous_period = rg.get("previous_period") if isinstance(rg, Mapping) else None

    if not comparison_period and rg_previous_period:
        comparison_period = rg_previous_period

    if rg_current_period:
        if dataset_period is None and raw_period and str(raw_period) != str(rg_current_period):
            dataset_period = raw_period
        reporting_period = rg_current_period
    else:
        reporting_period = raw_period

    return {
        "dataset_period": dataset_period,
        "reporting_period": reporting_period,
        "comparison_period": comparison_period,
        "previous_period": comparison_period,
        "current": current,
        "previous": previous,
        "unrecognized": unrecognized,
        "source": kpi_results,
    }


def analyse_kpi_movements(data: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Compare available current and previous numeric KPI values.

    Percentage change is omitted when the prior value is zero or unavailable.
    A KPI's supplied ``unit`` is retained in each movement record.
    """
    movements: list[dict[str, Any]] = []
    for name in KPI_ALIASES:
        current_raw = data["current"].get(name)
        previous_raw = data["previous"].get(name)
        cur = _number(_value(current_raw))
        prev = _number(_value(previous_raw))
        if cur is None or prev is None:
            continue
        delta = cur - prev
        pct = (delta / abs(prev) * 100.0) if prev != 0 else None
        direction = "increasing" if delta > 0 else "decreasing" if delta < 0 else "unchanged"
        favorable, assessment = classify_movement_assessment(name, direction)
        movements.append(
            {
                "kpi": name,
                "current": _value(current_raw),
                "previous": _value(previous_raw),
                "absolute_change": delta,
                "percentage_change": pct,
                "direction": direction,
                "favorable": favorable,
                "assessment": assessment,
                "significant": pct is not None and abs(pct) >= SIGNIFICANT_CHANGE_PCT,
                "unit": current_raw.get("unit") if isinstance(current_raw, Mapping) else None,
            }
        )
    return movements


def _series(raw: Any) -> list[tuple[str, float]]:
    """Read a mapping or sequence of period/value records as a series."""
    raw = _value(raw)
    out: list[tuple[str, float]] = []
    if isinstance(raw, Mapping):
        for k, v in raw.items():
            target = v.get("value") if isinstance(v, Mapping) else v
            num = _number(target)
            if num is not None:
                out.append((str(k), num))
        return out
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        for i, item in enumerate(raw):
            if isinstance(item, Mapping):
                label = item.get("period", item.get("month", item.get("label", str(i + 1))))
                val = item.get("value", item.get("revenue"))
            else:
                label, val = str(i + 1), item
            num = _number(val)
            if num is not None:
                out.append((str(label), num))
    return out


def _top_items(raw: Any) -> list[tuple[str, float]]:
    """Extract item name and revenue from common ranked-list representations."""
    raw = _value(raw)
    items: list[tuple[Any, Any]] = []
    if isinstance(raw, Mapping):
        items = list(raw.items())
    elif isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        for row in raw:
            if isinstance(row, Mapping):
                name = row.get("product", row.get("name", row.get("description", "Unknown")))
                val = row.get("revenue", row.get("net_revenue", row.get("value")))
                items.append((name, val))
    else:
        return []

    parsed: list[tuple[str, float]] = []
    for name, val in items:
        target = val.get("revenue", val.get("value")) if isinstance(val, Mapping) else val
        num = _number(target)
        if num is not None:
            parsed.append((str(name), num))
    return sorted(parsed, key=lambda x: x[1], reverse=True)


def _simple_section(
    data: Mapping[str, Any],
    names: Sequence[str],
    labels: Mapping[str, str],
) -> list[str]:
    """Describe supplied KPI values and movements without inferring causes."""
    lines: list[str] = []
    movements = {m["kpi"]: m for m in analyse_kpi_movements(data)}
    for name in names:
        if name not in data["current"]:
            continue
        raw = data["current"][name]
        val = _value(raw)
        unit = raw.get("unit") if isinstance(raw, Mapping) else None
        line = f"{labels.get(name, name.replace('_', ' ').title())}: {_fmt(val, unit)}."
        m = movements.get(name)
        if m:
            pct = (
                "percentage change unavailable"
                if m["percentage_change"] is None
                else f"{abs(m['percentage_change']):.1f}%"
            )
            phrase = _assessment_phrase(m.get("assessment", ""))
            flag = " [10% review flag]" if m.get("significant") else ""
            line += (
                f" {m['direction'].capitalize()} {pct} versus previous period "
                f"({phrase}){flag}."
            )
        lines.append(line)
    return lines


def generate_revenue_commentary(data: Mapping[str, Any]) -> list[str]:
    """Summarize revenue and available monthly revenue history."""
    lines = _simple_section(data, ("net_revenue", "gross_sales", "revenue_growth"), {})
    raw = data["current"].get("monthly_revenue")
    hist = raw.get("history", raw.get("value", raw)) if isinstance(raw, Mapping) else raw
    points = _series(hist)
    if points:
        lines.append(
            "Monthly revenue: " + "; ".join(f"{p}: {_fmt(v)}" for p, v in points) + "."
        )
        if len(points) > 1:
            p0, p1 = points[-2:]
            change = p1[1] - p0[1]
            pct = (change / abs(p0[1]) * 100.0) if p0[1] != 0 else None
            direction_text = (
                "increased" if change > 0 else "decreased" if change < 0 else "was unchanged"
            )
            pct_text = (
                f" ({abs(pct):.1f}%)."
                if pct is not None
                else " (percentage change unavailable because the prior value was zero)."
            )
            lines.append(
                f"Month-on-month revenue {direction_text} from {p0[0]} to {p1[0]}{pct_text}"
            )
    elif "monthly_revenue" in data["current"]:
        lines += _simple_section(data, ("monthly_revenue",), {})
    return lines or ["Revenue commentary is unavailable because no revenue KPIs were supplied."]


def generate_sales_commentary(data: Mapping[str, Any]) -> list[str]:
    """Summarize order volume and average order value."""
    lines = _simple_section(data, ("total_orders", "average_order_value"), {})
    movements = {m["kpi"]: m for m in analyse_kpi_movements(data)}
    orders = movements.get("total_orders")
    aov = movements.get("average_order_value")
    net = movements.get("net_revenue")
    if orders and aov and net:
        lines.append(
            "Net revenue, order volume and average order value movements are shown together above; "
            "examine order count and total revenue alongside AOV before treating a shift in AOV "
            "as favourable or unfavourable."
        )
    return lines or ["Sales commentary is unavailable because order KPIs were not supplied."]


def generate_customer_commentary(data: Mapping[str, Any]) -> list[str]:
    """Summarize customer counts and repeat-purchase indicators."""
    lines = _simple_section(
        data,
        ("total_customers", "new_customers", "repeat_customer_rate", "customer_lifetime_revenue"),
        {},
    )
    if lines:
        lines.append(
            "Customer measures reflect the definitions and Customer ID coverage used by the KPI "
            "source; unidentified customers are not inferred or counted here."
        )
    else:
        lines = ["Customer commentary is unavailable because no customer KPIs were supplied."]
    return lines


def generate_product_commentary(data: Mapping[str, Any]) -> list[str]:
    """Report leading supplied products and concentration when a denominator exists."""
    items = _top_items(data["current"].get("top_10_products"))
    if not items:
        return ["Product commentary is unavailable because ranked product revenue was not supplied."]
    total = sum(v for _, v in items)
    lines = [
        "Highest revenue-generating products in the supplied ranking: "
        + "; ".join(f"{n} ({_fmt(v)})" for n, v in items[:10])
        + "."
    ]
    net = _number(_value(data["current"].get("net_revenue")))
    if net is not None and net > 0:
        share = total / net * 100.0
        lines.append(
            f"The supplied top-product total is {share:.1f}% of net revenue; this is a top-10 "
            "concentration indicator, not a complete product distribution."
        )
        if share >= 50:
            lines.append(
                "The top 10 represent at least half of net revenue, indicating material "
                "concentration in the available ranking."
            )
    else:
        lines.append(
            "Product concentration cannot be quantified against net revenue because a positive "
            "net revenue total is unavailable."
        )
    return lines


def generate_country_commentary(data: Mapping[str, Any]) -> list[str]:
    """Report leading country revenue and supported market shares."""
    countries = _top_items(data["current"].get("revenue_by_country"))
    if not countries:
        return ["Geographical commentary is unavailable because country revenue was not supplied."]
    total = sum(v for _, v in countries)
    net = _number(_value(data["current"].get("net_revenue")))
    lines = [
        "Highest revenue-generating countries in the supplied data: "
        + "; ".join(f"{c} ({_fmt(v)})" for c, v in countries[:5])
        + "."
    ]
    if net is not None and net > 0:
        lines.append(
            f"The listed countries sum to {_fmt(total)}, equal to {total / net * 100.0:.1f}% of "
            "net revenue; confirm the source ranking's coverage before treating this as a complete "
            "market split."
        )
    return lines


def generate_return_commentary(data: Mapping[str, Any]) -> list[str]:
    """Describe return rate movements and suggest investigation only with evidence."""
    lines = _simple_section(data, ("return_rate",), {})
    if not lines:
        return ["Returns commentary is unavailable because return rate was not supplied."]
    mov = next((m for m in analyse_kpi_movements(data) if m["kpi"] == "return_rate"), None)
    if mov and mov["direction"] == "increasing":
        lines.append(
            "The higher return rate is potentially unfavourable and warrants review. Product or "
            "country rankings may help prioritize checks, but the available figures do not "
            "establish a cause."
        )
    if "net_revenue" in data["current"]:
        lines.append(
            "Net revenue is reported separately; the supplied return-rate result alone does not "
            "quantify the returns' financial impact."
        )
    return lines


def generate_recommendations(data: Mapping[str, Any]) -> list[dict[str, str]]:
    """Create evidence-linked practical actions; omit unsupported suggestions."""
    recs: list[dict[str, str]] = []
    movements = {m["kpi"]: m for m in analyse_kpi_movements(data)}

    ret = movements.get("return_rate")
    if ret and ret["direction"] == "increasing":
        pct_text = (
            f" by {abs(ret['percentage_change']):.1f}%"
            if ret["percentage_change"] is not None
            else ""
        )
        recs.append(
            {
                "evidence": f"Return rate increased{pct_text} versus the previous period (potentially unfavourable).",
                "action": (
                    "Review return patterns by product and country, where those breakdowns are "
                    "available, to identify where further investigation is warranted."
                ),
            }
        )

    repeat = movements.get("repeat_customer_rate")
    if repeat and repeat["direction"] == "decreasing":
        recs.append(
            {
                "evidence": "Repeat customer rate decreased versus the previous period.",
                "action": (
                    "Review repeat-purchase cohorts and customer engagement measures before "
                    "setting retention actions."
                ),
            }
        )

    for name, label in (("net_revenue", "Revenue"), ("revenue_growth", "Revenue growth")):
        m = movements.get(name)
        if m and m["direction"] == "decreasing":
            recs.append(
                {
                    "evidence": f"{label} decreased versus the previous period.",
                    "action": (
                        "Review monthly revenue and country results to locate the periods or "
                        "markets contributing to the decline."
                    ),
                }
            )
            break

    aov = movements.get("average_order_value")
    if aov and aov["direction"] != "unchanged":
        pct_text = (
            f" ({abs(aov['percentage_change']):.1f}%)"
            if aov["percentage_change"] is not None
            else ""
        )
        recs.append(
            {
                "evidence": (
                    f"Average order value {aov['direction']}{pct_text} versus the previous period "
                    "(requires investigation alongside order count and total revenue)."
                ),
                "action": (
                    "Review order volume, total revenue, order-value distribution and product mix "
                    "before deciding whether the AOV shift requires corrective action."
                ),
            }
        )

    items = _top_items(data["current"].get("top_10_products"))
    net = _number(_value(data["current"].get("net_revenue")))
    if items and net is not None and net > 0:
        share = sum(v for _, v in items) / net * 100.0
        if share >= 50.0:
            recs.append(
                {
                    "evidence": (
                        f"The supplied top 10 products account for {share:.1f}% of net revenue."
                    ),
                    "action": (
                        "Monitor availability and performance of leading products, and assess "
                        "the revenue exposure represented by this concentration."
                    ),
                }
            )

    return recs


def generate_executive_commentary(kpi_results: Mapping[str, Any]) -> dict[str, Any]:
    """Return the documented, report-ready executive commentary structure."""
    data = receive_kpi_results(kpi_results)
    movements = analyse_kpi_movements(data)
    groups = {
        "revenue_insights": generate_revenue_commentary(data),
        "sales_insights": generate_sales_commentary(data),
        "customer_insights": generate_customer_commentary(data),
        "product_insights": generate_product_commentary(data),
        "geographical_insights": generate_country_commentary(data),
        "returns_insights": generate_return_commentary(data),
    }
    significant = [m for m in movements if m["significant"]]
    up = sum(1 for m in movements if m["direction"] == "increasing")
    down = sum(1 for m in movements if m["direction"] == "decreasing")
    unchanged = len(movements) - up - down

    parts: list[str] = []
    if data["dataset_period"]:
        parts.append(f"Dataset period: {data['dataset_period']}")
    if data["reporting_period"]:
        parts.append(f"Reporting period: {data['reporting_period']}")
    if data["comparison_period"]:
        parts.append(f"Comparison period: {data['comparison_period']}")

    header = ". ".join(parts) + ("." if parts else "")
    counts = (
        f"{len(movements)} KPI movement(s) compared: {up} increased, {down} decreased and "
        f"{unchanged} unchanged."
    )
    summary = f"{header} {counts}".strip() if header else counts

    if significant:
        summary += (
            f" {len(significant)} crossed the {SIGNIFICANT_CHANGE_PCT:.0f}% "
            "reporting flag threshold (a review flag, not proof of commercial significance)."
        )
    elif not movements:
        summary += " Previous-period comparisons were not available."

    risks: list[str] = []
    opportunities: list[str] = []
    if any(m["kpi"] == "return_rate" and m["direction"] == "increasing" for m in movements):
        risks.append(
            "Return rate increased (potentially unfavourable); investigate product and country details."
        )
    if any(m["kpi"] == "repeat_customer_rate" and m["direction"] == "decreasing" for m in movements):
        risks.append("Repeat customer rate decreased; review retention indicators.")
    if any(
        m["kpi"] in {"net_revenue", "revenue_growth"} and m["direction"] == "decreasing"
        for m in movements
    ):
        risks.append("Revenue weakened versus the previous period.")
    if any(
        m["kpi"] in {"net_revenue", "total_customers", "new_customers"}
        and m["direction"] == "increasing"
        for m in movements
    ):
        opportunities.append(
            "Available revenue or customer measures increased (generally favourable); assess the "
            "trend alongside product, country and retention results."
        )

    return {
        "dataset_period": data["dataset_period"],
        "reporting_period": data["reporting_period"],
        "comparison_period": data["comparison_period"],
        "previous_period": data["comparison_period"],
        "executive_performance_summary": summary,
        **groups,
        "significant_kpi_movements": significant,
        "all_comparable_kpi_movements": movements,
        "business_risks": risks,
        "business_opportunities": opportunities,
        "recommended_management_actions": generate_recommendations(data),
        "data_gaps": [
            f"{name.replace('_', ' ').title()} was not supplied."
            for name in KPI_ALIASES
            if name not in data["current"]
        ],
        "unrecognized_input_fields": data["unrecognized"],
    }


def _parse_csv_value(raw_val: Any, fmt: str | None) -> Any:
    if raw_val is None or (isinstance(raw_val, float) and math.isnan(raw_val)):
        return None
    text = str(raw_val).strip()
    if text == "":
        return None
    if fmt in {"json", "json_customer_id_to_revenue"}:
        return json.loads(text)
    num = _number(text)
    return num if num is not None else text


def load_kpi_results_csv(input_file: Path) -> dict[str, Any]:
    """Load the CSV written by ``kpi_analytics.save_kpi_results`` into commentary input."""
    df = pd.read_csv(input_file, encoding="utf-8-sig")
    if df.empty:
        return {"current": {}, "previous": {}}

    if "kpi_key" not in df.columns or "value" not in df.columns:
        return dict(zip(df.iloc[:, 0], df.iloc[:, 1]))

    current: dict[str, Any] = {}
    previous: dict[str, Any] = {}
    dataset_period: Any = None
    reporting_period: Any = None
    comparison_period: Any = None

    for _, row in df.iterrows():
        key = str(row.get("kpi_key", "")).strip()
        if not key:
            continue
        if "dataset_period" in df.columns and dataset_period is None:
            dp = row.get("dataset_period")
            if pd.notna(dp) and str(dp).strip():
                dataset_period = str(dp).strip()
        if reporting_period is None and "reporting_period" in df.columns:
            rp = row.get("reporting_period")
            if pd.notna(rp) and str(rp).strip():
                reporting_period = str(rp).strip()
        if comparison_period is None:
            for col in ("comparison_period", "previous_period"):
                if col in df.columns:
                    cp = row.get(col)
                    if pd.notna(cp) and str(cp).strip():
                        comparison_period = str(cp).strip()
                        break

        fmt = (
            str(row["value_format"]).strip()
            if "value_format" in df.columns and pd.notna(row["value_format"])
            else None
        )
        parsed_val = _parse_csv_value(row.get("value"), fmt)
        unit = (
            str(row["unit"]).strip()
            if "unit" in df.columns and pd.notna(row["unit"]) and str(row["unit"]).strip()
            else None
        )

        entry: dict[str, Any] = {"value": parsed_val}
        if unit:
            entry["unit"] = unit
        if key == "monthly_revenue" and isinstance(parsed_val, list):
            entry["history"] = parsed_val
        if "status" in df.columns and pd.notna(row["status"]) and str(row["status"]).strip():
            entry["status"] = str(row["status"]).strip()
        if "reason" in df.columns and pd.notna(row["reason"]) and str(row["reason"]).strip():
            entry["reason"] = str(row["reason"]).strip()

        if key == "revenue_growth":
            for col in ("current_period", "current_revenue", "previous_revenue"):
                if col in df.columns and pd.notna(row[col]) and str(row[col]).strip() != "":
                    entry[col] = _parse_csv_value(row[col], None)

        current[key] = entry

        if (
            "previous_value" in df.columns
            and pd.notna(row["previous_value"])
            and str(row["previous_value"]).strip() != ""
        ):
            previous[key] = _parse_csv_value(row["previous_value"], None)

    return {
        "dataset_period": dataset_period,
        "reporting_period": reporting_period,
        "comparison_period": comparison_period,
        "previous_period": comparison_period,
        "current": current,
        "previous": previous,
    }


def main() -> None:
    project_root = Path(__file__).resolve().parent.parent

    input_file = project_root / "data" / "processed" / "kpi_results.csv"
    output_file = project_root / "data" / "processed" / "executive_commentary.json"

    print("Loading KPI results...")

    if not input_file.exists():
        raise FileNotFoundError(f"KPI results not found: {input_file}")

    kpi_results = load_kpi_results_csv(input_file)

    print("Generating executive commentary...")

    commentary = generate_executive_commentary(kpi_results)

    output_file.parent.mkdir(parents=True, exist_ok=True)

    with open(output_file, "w", encoding="utf-8") as file:
        json.dump(commentary, file, indent=4, ensure_ascii=False)

    print("\nExecutive commentary generated successfully.")
    print(f"Output saved to: {output_file}")

    print("\nEXECUTIVE PERFORMANCE SUMMARY")
    print(commentary["executive_performance_summary"])

    print("\nRECOMMENDED MANAGEMENT ACTIONS")
    for recommendation in commentary["recommended_management_actions"]:
        print(f"- Evidence: {recommendation['evidence']}")
        print(f"  Action: {recommendation['action']}")


if __name__ == "__main__":
    main()