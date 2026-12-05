"""Generate a board-ready executive report combining KPIs, commentary, and data lineage/quality notes.

Reads ``data/processed/kpi_results.csv`` and ``data/processed/executive_commentary.json``
(and optional ingestion/quarantine logs when available) to produce a consolidated
Markdown report (and optional JSON summary) without mutating upstream outputs.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

DEFAULT_KPI_CSV = Path("data") / "processed" / "kpi_results.csv"
DEFAULT_COMMENTARY_JSON = Path("data") / "processed" / "executive_commentary.json"
DEFAULT_REPORT_MD = Path("reports") / "executive_board_report.md"
DEFAULT_REPORT_JSON = Path("reports") / "executive_board_report.json"
DEFAULT_QUARANTINE_CSV = Path("data") / "quarantine" / "quarantine_rows.csv"
DEFAULT_INGESTION_LOG = Path("logs") / "ingestion.log"

DISPLAY_ORDER: tuple[tuple[str, str], ...] = (
    ("net_revenue", "Net Revenue"),
    ("gross_sales", "Gross Sales"),
    ("revenue_growth", "Revenue Growth"),
    ("total_orders", "Total Orders"),
    ("average_order_value", "Average Order Value"),
    ("total_customers", "Total Customers"),
    ("new_customers", "New Customers"),
    ("repeat_customer_rate", "Repeat Customer Rate"),
    ("return_rate", "Return Rate"),
    ("monthly_revenue", "Monthly Revenue"),
    ("revenue_by_country", "Revenue by Country"),
    ("top_10_products", "Top 10 Products"),
    ("customer_lifetime_revenue", "Customer Lifetime Revenue"),
)


def find_project_root(explicit: Path | str | None = None) -> Path:
    """Resolve the project root directory cleanly across ``src/`` and root invocations."""
    if explicit:
        return Path(explicit).expanduser().resolve()
    script_dir = Path(__file__).resolve().parent
    for candidate in (script_dir.parent, script_dir, Path.cwd()):
        if (candidate / "data").is_dir() or (candidate / "src").is_dir():
            return candidate
    return script_dir.parent


def _to_float(val: Any) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _parse_cell(raw_val: Any, fmt: str | None = None) -> Any:
    if raw_val is None or (isinstance(raw_val, float) and math.isnan(raw_val)):
        return None
    text = str(raw_val).strip()
    if text == "":
        return None
    if fmt in {"json", "json_customer_id_to_revenue"}:
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    num = _to_float(text)
    return num if num is not None else text


def _format_metric_value(val: Any, unit: str | None = None, status: str | None = None) -> str:
    if str(status or "").strip().lower() == "unavailable":
        return "Unavailable"
    num = _to_float(val)
    if num is not None:
        formatted = f"{num:,.0f}" if num.is_integer() else f"{num:,.2f}"
        if unit == "percent":
            return f"{formatted}%"
        return f"{formatted} {unit}".strip() if unit else formatted
    if val is None or str(val).strip() == "":
        return "Unavailable"
    if isinstance(val, list):
        return f"{len(val)} items"
    if isinstance(val, Mapping):
        return f"{len(val)} entries"
    return str(val)


def load_kpi_table(csv_path: Path) -> list[dict[str, Any]]:
    """Load KPI rows from ``kpi_results.csv`` into normalized dictionaries."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"KPI results file not found: {csv_path}")

    df = pd.read_csv(csv_path, encoding="utf-8-sig")
    if df.empty:
        return []

    records: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        key = str(row.get("kpi_key", "")).strip()
        if not key:
            continue
        fmt = (
            str(row["value_format"]).strip()
            if "value_format" in df.columns and pd.notna(row["value_format"])
            else None
        )
        parsed_val = _parse_cell(row.get("value"), fmt)
        prev_val = _parse_cell(row.get("previous_value")) if "previous_value" in df.columns else None
        unit = str(row["unit"]).strip() if "unit" in df.columns and pd.notna(row["unit"]) else ""
        status = (
            str(row["status"]).strip() if "status" in df.columns and pd.notna(row["status"]) else ""
        )
        reason = (
            str(row["reason"]).strip() if "reason" in df.columns and pd.notna(row["reason"]) else ""
        )
        name = (
            str(row["kpi_name"]).strip()
            if "kpi_name" in df.columns and pd.notna(row["kpi_name"]) and str(row["kpi_name"]).strip()
            else key.replace("_", " ").title()
        )

        records.append(
            {
                "kpi_key": key,
                "kpi_name": name,
                "value": parsed_val,
                "previous_value": prev_val,
                "unit": unit,
                "status": status,
                "reason": reason,
                "definition": str(row["definition"]).strip()
                if "definition" in df.columns and pd.notna(row["definition"])
                else "",
                "reporting_period": str(row["reporting_period"]).strip()
                if "reporting_period" in df.columns and pd.notna(row["reporting_period"])
                else "",
                "previous_period": str(row["previous_period"]).strip()
                if "previous_period" in df.columns and pd.notna(row["previous_period"])
                else "",
            }
        )
    return records


def load_commentary(json_path: Path) -> dict[str, Any]:
    """Load executive commentary JSON generated by ``kpi_commentary.py``."""
    if not json_path.is_file():
        raise FileNotFoundError(f"Executive commentary file not found: {json_path}")
    with json_path.open(encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, Mapping):
        raise ValueError("Executive commentary JSON must be a top-level object.")
    return dict(data)


def inspect_optional_audit_artifacts(
    project_root: Path,
    quarantine_path: Path | None = None,
    log_path: Path | None = None,
) -> dict[str, Any]:
    """Collect optional ingestion/quarantine reconciliation facts without failing if absent."""
    q_path = quarantine_path or (project_root / DEFAULT_QUARANTINE_CSV)
    l_path = log_path or (project_root / DEFAULT_INGESTION_LOG)

    audit: dict[str, Any] = {
        "quarantine_file_present": q_path.is_file(),
        "quarantine_rows": None,
        "ingestion_log_present": l_path.is_file(),
        "reconciliation_status": None,
        "records_extracted": None,
        "records_clean": None,
        "records_quarantined": None,
    }

    if q_path.is_file():
        try:
            q_df = pd.read_csv(q_path, encoding="utf-8-sig")
            audit["quarantine_rows"] = int(len(q_df))
        except Exception:
            audit["quarantine_rows"] = None

    if l_path.is_file():
        try:
            text = l_path.read_text(encoding="utf-8", errors="replace")
            m_rec = re.search(
                r"Reconciliation \(raw = clean \+ quarantine\):\s*(OK|FAILED)",
                text,
            )
            if m_rec:
                audit["reconciliation_status"] = m_rec.group(1)

            for field_name, pattern in (
                ("records_extracted", r"Records extracted:\s*([0-9,]+)"),
                ("records_clean", r"Records cleaned:\s*([0-9,]+)"),
                ("records_quarantined", r"Records quarantined:\s*([0-9,]+)"),
            ):
                matches = re.findall(pattern, text)
                if matches:
                    audit[field_name] = int(matches[-1].replace(",", ""))
        except Exception:
            pass

    return audit


def _render_bullets(items: Sequence[Any], empty_message: str) -> list[str]:
    if not items:
        return [f"- {empty_message}"]
    lines: list[str] = []
    for item in items:
        if isinstance(item, Mapping):
            ev = item.get("evidence", "")
            act = item.get("action", "")
            if ev and act:
                lines.append(f"- **Evidence:** {ev}  \n  **Action:** {act}")
            else:
                lines.append(f"- {json.dumps(item, ensure_ascii=False)}")
        else:
            lines.append(f"- {item}")
    return lines


def build_report_payload(
    kpi_records: Sequence[Mapping[str, Any]],
    commentary: Mapping[str, Any],
    audit: Mapping[str, Any],
) -> dict[str, Any]:
    """Assemble a structured report payload from KPIs, commentary, and audit notes."""
    by_key = {str(r["kpi_key"]): dict(r) for r in kpi_records}

    ordered_kpis: list[dict[str, Any]] = []
    seen: set[str] = set()
    for key, label in DISPLAY_ORDER:
        if key in by_key:
            item = dict(by_key[key])
            item["display_name"] = label
            ordered_kpis.append(item)
            seen.add(key)
    for key, item in by_key.items():
        if key not in seen:
            enriched = dict(item)
            enriched["display_name"] = item.get("kpi_name") or key.replace("_", " ").title()
            ordered_kpis.append(enriched)

    dataset_period = commentary.get("dataset_period") or ""
    reporting_period = (
        commentary.get("reporting_period")
        or (ordered_kpis[0].get("reporting_period") if ordered_kpis else "")
        or "Unspecified"
    )
    comparison_period = (
        commentary.get("comparison_period")
        or commentary.get("previous_period")
        or (ordered_kpis[0].get("previous_period") if ordered_kpis else "")
        or "Not available"
    )

    data_limitations: list[str] = []
    for rec in ordered_kpis:
        if str(rec.get("status", "")).strip().lower() == "unavailable" and rec.get("reason"):
            data_limitations.append(f"{rec['display_name']}: {rec['reason']}")
    for gap in commentary.get("data_gaps") or []:
        data_limitations.append(str(gap))
    if not data_limitations:
        data_limitations.append(
            "KPIs reflect supplied transaction records, Customer ID coverage, and upstream "
            "classification rules; verify source completeness before making capital commitments."
        )

    return {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "dataset_period": dataset_period,
        "reporting_period": reporting_period,
        "comparison_period": comparison_period,
        "executive_performance_summary": commentary.get("executive_performance_summary", ""),
        "kpis": ordered_kpis,
        "movements": commentary.get("all_comparable_kpi_movements") or [],
        "significant_movements": commentary.get("significant_kpi_movements") or [],
        "insights": {
            "revenue": commentary.get("revenue_insights") or [],
            "sales": commentary.get("sales_insights") or [],
            "customer": commentary.get("customer_insights") or [],
            "product": commentary.get("product_insights") or [],
            "geographical": commentary.get("geographical_insights") or [],
            "returns": commentary.get("returns_insights") or [],
        },
        "business_risks": commentary.get("business_risks") or [],
        "business_opportunities": commentary.get("business_opportunities") or [],
        "recommended_management_actions": commentary.get("recommended_management_actions") or [],
        "audit": dict(audit),
        "data_limitations": data_limitations,
    }


def render_markdown_report(payload: Mapping[str, Any]) -> str:
    """Render the report payload into a clean Markdown board report."""
    lines: list[str] = [
        "# Executive KPI & Board Report",
        "",
        f"- **Generated:** {payload.get('generated_at_utc', 'N/A')}",
        f"- **Reporting Period:** {payload.get('reporting_period', 'N/A')}",
        f"- **Comparison Period:** {payload.get('comparison_period', 'N/A')}",
    ]
    if payload.get("dataset_period"):
        lines.append(f"- **Dataset Span:** {payload['dataset_period']}")

    lines.extend(
        [
            "",
            "## Executive Performance Summary",
            "",
            payload.get("executive_performance_summary") or "No summary available.",
            "",
            "## Key Performance Indicators",
            "",
            "| KPI | Current Value | Previous Value | Status / Notes |",
            "| --- | --- | --- | --- |",
        ]
    )

    for rec in payload.get("kpis") or []:
        cur_str = _format_metric_value(
            rec.get("value"),
            unit=rec.get("unit"),
            status=rec.get("status"),
        )
        prev_str = (
            _format_metric_value(rec.get("previous_value"), unit=rec.get("unit"))
            if rec.get("previous_value") is not None
            else "—"
        )
        status_note = rec.get("reason") or rec.get("status") or "—"
        lines.append(f"| {rec['display_name']} | {cur_str} | {prev_str} | {status_note} |")

    lines.extend(["", "## Period-over-Period Movements", ""])
    movements = payload.get("movements") or []
    if not movements:
        lines.append("- No comparable prior-period KPI movements available.")
    else:
        lines.extend(
            [
                "| KPI | Direction | Change (%) | Assessment | 10% Flag |",
                "| --- | --- | --- | --- | --- |",
            ]
        )
        for m in movements:
            pct = m.get("percentage_change")
            pct_str = f"{pct:+.1f}%" if isinstance(pct, (int, float)) and math.isfinite(pct) else "N/A"
            flag = "Yes" if m.get("significant") else "No"
            lines.append(
                f"| {m.get('kpi')} | {m.get('direction', '—')} | {pct_str} | "
                f"{m.get('assessment', '—')} | {flag} |"
            )

    insights = payload.get("insights") or {}
    section_titles = (
        ("revenue", "Revenue Commentary"),
        ("sales", "Sales & Order Volume Commentary"),
        ("customer", "Customer Commentary"),
        ("product", "Product Concentration Commentary"),
        ("geographical", "Geographical Commentary"),
        ("returns", "Returns Commentary"),
    )
    for key, title in section_titles:
        lines.extend(["", f"## {title}", ""])
        lines.extend(_render_bullets(insights.get(key) or [], f"No {title.lower()} available."))

    lines.extend(["", "## Risks & Opportunities", "", "### Business Risks", ""])
    lines.extend(_render_bullets(payload.get("business_risks") or [], "No specific risks flagged."))

    lines.extend(["", "### Business Opportunities", ""])
    lines.extend(
        _render_bullets(
            payload.get("business_opportunities") or [],
            "No specific opportunities flagged.",
        )
    )

    lines.extend(["", "## Recommended Management Actions", ""])
    lines.extend(
        _render_bullets(
            payload.get("recommended_management_actions") or [],
            "No management actions triggered by current rules.",
        )
    )

    audit = payload.get("audit") or {}
    lines.extend(["", "## Data Audit & Reconciliation", ""])
    if audit.get("reconciliation_status"):
        lines.append(f"- **Ingestion Reconciliation:** {audit['reconciliation_status']}")
    if audit.get("records_extracted") is not None:
        lines.append(
            f"- **Pipeline Counts:** Extracted {audit['records_extracted']:,} | "
            f"Clean {audit.get('records_clean', 0):,} | "
            f"Quarantined {audit.get('records_quarantined', 0):,}"
        )
    elif audit.get("quarantine_file_present") and audit.get("quarantine_rows") is not None:
        lines.append(f"- **Quarantine File Rows:** {audit['quarantine_rows']:,}")
    else:
        lines.append("- Optional ingestion log/quarantine counts not found on disk.")

    lines.extend(["", "## Data Limitations & Caveats", ""])
    lines.extend(_render_bullets(payload.get("data_limitations") or [], "None recorded."))
    lines.append("")

    return "\n".join(lines)


def generate_executive_report(
    project_root: Path | str | None = None,
    kpi_csv: Path | str | None = None,
    commentary_json: Path | str | None = None,
    output_md: Path | str | None = None,
    output_json: Path | str | None = None,
) -> dict[str, Path]:
    """Build and write the executive report Markdown and JSON files."""
    root = find_project_root(project_root)
    kpi_path = Path(kpi_csv) if kpi_csv else (root / DEFAULT_KPI_CSV)
    comm_path = Path(commentary_json) if commentary_json else (root / DEFAULT_COMMENTARY_JSON)
    md_path = Path(output_md) if output_md else (root / DEFAULT_REPORT_MD)
    json_path = Path(output_json) if output_json else (root / DEFAULT_REPORT_JSON)

    kpi_records = load_kpi_table(kpi_path)
    commentary = load_commentary(comm_path)
    audit = inspect_optional_audit_artifacts(root)
    payload = build_report_payload(kpi_records, commentary, audit)
    markdown_text = render_markdown_report(payload)

    md_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.parent.mkdir(parents=True, exist_ok=True)

    md_path.write_text(markdown_text, encoding="utf-8")
    json_path.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )

    return {"markdown": md_path, "json": json_path}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate the Executive KPI & Board Report from KPIs and commentary."
    )
    parser.add_argument("--project-root", type=Path, default=None, help="Project root path")
    parser.add_argument("--kpi-csv", type=Path, default=None, help="Path to kpi_results.csv")
    parser.add_argument(
        "--commentary-json",
        type=Path,
        default=None,
        help="Path to executive_commentary.json",
    )
    parser.add_argument("--output-md", type=Path, default=None, help="Output Markdown report path")
    parser.add_argument("--output-json", type=Path, default=None, help="Output JSON report path")
    args = parser.parse_args(argv)

    outputs = generate_executive_report(
        project_root=args.project_root,
        kpi_csv=args.kpi_csv,
        commentary_json=args.commentary_json,
        output_md=args.output_md,
        output_json=args.output_json,
    )
    print(f"Markdown report written to: {outputs['markdown']}")
    print(f"JSON report written to:     {outputs['json']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())