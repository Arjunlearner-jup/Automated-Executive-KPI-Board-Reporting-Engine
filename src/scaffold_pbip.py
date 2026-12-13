from __future__ import annotations

"""Generate a PBIP report from the current exec_board_reporting schema.

Run from the project root:
    python src/scaffold_pbip.py

This generator does not connect to MySQL. It creates a model for the four
verified transactional tables only. Existing generated model/report folders
are backed up before replacement.
"""

import argparse
import json
import shutil
import sys
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import config  # noqa: E402

PAGE_WIDTH = 1280
PAGE_HEIGHT = 720
REPORT_VERSION = "5.55"
THEME_NAME = "CY24SU06"

PAGES = [
    "Executive KPI Overview",
    "Revenue & Geography",
    "Customer Cohorts & Transaction Quality",
]

# Exact columns from the supplied MySQL CREATE TABLE output.
TABLE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "dim_date": [
        ("date_key", "int64"),
        ("full_date", "dateTime"),
        ("calendar_year", "int64"),
        ("calendar_quarter", "int64"),
        ("calendar_month", "int64"),
        ("month_name", "string"),
        ("day_of_month", "int64"),
        ("day_name", "string"),
        ("day_of_week", "int64"),
        ("is_weekend", "boolean"),
    ],
    "dim_customer_cohort": [
        ("customer_key", "int64"),
        ("customer_id", "string"),
        ("cohort_date_key", "int64"),
        ("cohort_year", "int64"),
        ("cohort_month", "int64"),
    ],
    "dim_geography": [
        ("geography_key", "int64"),
        ("country", "string"),
        ("region", "string"),
        ("continent", "string"),
    ],
    "fact_actuals": [
        ("transaction_id", "int64"),
        ("date_key", "int64"),
        ("geography_key", "int64"),
        ("customer_key", "int64"),
        ("invoice_no", "string"),
        ("stock_code", "string"),
        ("quantity", "int64"),
        ("gross_sales_value", "double"),
        ("return_value", "double"),
        ("net_revenue", "double"),
        ("transaction_type", "string"),
        ("is_cancelled", "boolean"),
        ("is_return", "boolean"),
    ],
}

DIM_KEYS = {
    "dim_date": "date_key",
    "dim_customer_cohort": "customer_key",
    "dim_geography": "geography_key",
}


def lineage() -> str:
    return str(uuid.uuid4())


def write_utf8(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content.lstrip("\ufeff"), encoding="utf-8", newline="\n")


def write_json(path: Path, payload: Any) -> None:
    write_utf8(path, json.dumps(payload, indent=2, ensure_ascii=False))


def build_table_tmdl(
    name: str,
    columns: list[tuple[str, str]],
    mysql_server: str,
    mysql_database: str,
) -> str:
    key_col = DIM_KEYS.get(name)
    column_blocks = []
    for col, dtype in columns:
        key_line = "\n\t\tisKey" if col == key_col else ""
        column_blocks.append(
            f"\tcolumn {col}\n"
            f"\t\tdataType: {dtype}{key_line}\n"
            f"\t\tlineageTag: {lineage()}\n"
            f"\t\tsummarizeBy: none\n"
            f"\t\tsourceColumn: {col}"
        )
    return (
        f"table {name}\n"
        f"\tlineageTag: {lineage()}\n\n"
        + "\n\n".join(column_blocks)
        + "\n\n"
        f"\tpartition {name} = m\n"
        f"\t\tmode: import\n"
        f"\t\tsource =\n"
        f"\t\t\tlet\n"
        f'\t\t\t    Source = MySQL.Database("{mysql_server}", "{mysql_database}"),\n'
        f'\t\t\t    SourceTable = Source{{[Schema="{mysql_database}",Item="{name}"]}}[Data]\n'
        f"\t\t\tin\n"
        f"\t\t\t    SourceTable\n"
    )


def tmdl_model() -> str:
    refs = "\n".join(f"ref table {name}" for name in [*TABLE_SCHEMAS, "_Measures"])
    return (
        "model Model\n"
        "\tculture: en-US\n"
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
        "\tsourceQueryCulture: en-US\n"
        "\tdataAccessOptions\n"
        "\t\tlegacyRedirects\n"
        "\t\treturnErrorValuesAsNull\n\n"
        f"{refs}\n"
    )


def tmdl_measures() -> str:
    # Completed orders are distinct invoice numbers on sale rows only.
    measures = [
        ("Net Revenue", "SUM(fact_actuals[net_revenue])", "#,##0.00"),
        ("Gross Sales", "SUM(fact_actuals[gross_sales_value])", "#,##0.00"),
        (
            "Total Orders",
            'CALCULATE(DISTINCTCOUNT(fact_actuals[invoice_no]), fact_actuals[is_cancelled] = FALSE(), fact_actuals[transaction_type] = "sale")',
            "#,##0",
        ),
        (
            "Total Customers",
            'CALCULATE(DISTINCTCOUNT(fact_actuals[customer_key]), fact_actuals[is_cancelled] = FALSE(), fact_actuals[transaction_type] = "sale")',
            "#,##0",
        ),
        (
            "Net Revenue per Order",
            "DIVIDE([Net Revenue], [Total Orders])",
            "#,##0.00",
        ),
        ("Cancellation Lines", 'CALCULATE(COUNTROWS(fact_actuals), fact_actuals[transaction_type] = "cancellation")', "#,##0"),
        ("Unlinked Negative Lines", 'CALCULATE(COUNTROWS(fact_actuals), fact_actuals[transaction_type] = "unlinked_negative")', "#,##0"),
        ("Confirmed Return Lines", 'CALCULATE(COUNTROWS(fact_actuals), fact_actuals[is_return] = TRUE())', "#,##0"),
        ("Confirmed Return Value", "SUM(fact_actuals[return_value])", "#,##0.00"),
        ("Transaction Lines", "COUNTROWS(fact_actuals)", "#,##0"),
        ("Units Sold", 'CALCULATE(SUM(fact_actuals[quantity]), fact_actuals[transaction_type] = "sale")', "#,##0"),
    ]
    parts = [
        f"\tmeasure '{name}' = {expr}\n"
        f"\t\tformatString: {fmt}\n"
        f"\t\tlineageTag: {lineage()}"
        for name, expr, fmt in measures
    ]
    return (
        "table _Measures\n"
        f"\tlineageTag: {lineage()}\n\n"
        + "\n\n".join(parts)
        + "\n\n\tcolumn HiddenCol\n"
        "\t\tdataType: int64\n"
        "\t\tisHidden\n"
        f"\t\tlineageTag: {lineage()}\n"
        "\t\tsummarizeBy: none\n"
        "\t\tsourceColumn: [Value]\n\n"
        "\tpartition _Measures = calculated\n"
        "\t\tmode: import\n"
        "\t\tsource = {0}\n"
    )


def tmdl_relationships() -> str:
    relationships = [
        ("fact_actuals.date_key", "dim_date.date_key"),
        ("fact_actuals.geography_key", "dim_geography.geography_key"),
        ("fact_actuals.customer_key", "dim_customer_cohort.customer_key"),
    ]
    return "\n\n".join(
        f"relationship {lineage()}\n\tfromColumn: {from_col}\n\ttoColumn: {to_col}"
        for from_col, to_col in relationships
    ) + "\n"


def column_select(alias: str, table: str, column: str) -> dict[str, Any]:
    return {
        "Column": {
            "Expression": {"SourceRef": {"Source": alias}},
            "Property": column,
        },
        "Name": f"{table}.{column}",
    }


def measure_select(name: str) -> dict[str, Any]:
    return {
        "Measure": {
            "Expression": {"SourceRef": {"Source": "m"}},
            "Property": name,
        },
        "Name": f"_Measures.{name}",
    }


def visual(
    vid: str,
    kind: str,
    x: int,
    y: int,
    w: int,
    h: int,
    order: int,
    projections: dict[str, Any],
    selects: list[dict[str, Any]],
    tables: list[tuple[str, str]],
) -> dict[str, Any]:
    query = {
        "Version": 2,
        "From": [{"Name": alias, "Entity": table, "Type": 0} for alias, table in tables],
        "Select": selects,
    }
    cfg = {
        "name": vid,
        "layouts": [{
            "id": 0,
            "position": {
                "x": x, "y": y, "z": order * 1000,
                "width": w, "height": h, "tabOrder": order,
            },
        }],
        "singleVisual": {
            "visualType": kind,
            "projections": projections,
            "prototypeQuery": query,
            "drillFilterOtherVisuals": True,
        },
    }
    return {
        "x": x, "y": y, "z": order * 1000,
        "width": w, "height": h, "tabOrder": order,
        "config": json.dumps(cfg, separators=(",", ":")),
        "filters": "[]",
    }


def header(title: str, subtitle: str) -> dict[str, Any]:
    cfg = {
        "name": "vis_page_header",
        "layouts": [{
            "id": 0,
            "position": {"x": 20, "y": 12, "z": 1000, "width": 1240, "height": 48, "tabOrder": 1},
        }],
        "singleVisual": {
            "visualType": "textbox",
            "drillFilterOtherVisuals": True,
            "objects": {
                "general": [{
                    "properties": {
                        "paragraphs": [
                            {"textRuns": [{"value": title, "textStyle": {"fontWeight": "bold", "fontSize": "20pt", "color": "#1B365D"}}]},
                            {"textRuns": [{"value": subtitle, "textStyle": {"fontSize": "9pt", "color": "#666666"}}]},
                        ]
                    }
                }]
            },
        },
    }
    return {
        "x": 20, "y": 12, "z": 1000, "width": 1240, "height": 48, "tabOrder": 1,
        "config": json.dumps(cfg, separators=(",", ":")),
        "filters": "[]",
    }


def card(name: str, vid: str, x: int, y: int, order: int) -> dict[str, Any]:
    return visual(
        vid, "card", x, y, 280, 100, order,
        {"Values": [{"queryRef": f"_Measures.{name}", "active": True}]},
        [measure_select(name)],
        [("m", "_Measures")],
    )


def chart(
    vid: str, kind: str, table: str, category: str, measure: str,
    x: int, y: int, w: int, h: int, order: int,
) -> dict[str, Any]:
    return visual(
        vid, kind, x, y, w, h, order,
        {
            "Category": [{"queryRef": f"{table}.{category}", "active": True}],
            "Y": [{"queryRef": f"_Measures.{measure}", "active": True}],
        },
        [column_select("c", table, category), measure_select(measure)],
        [("c", table), ("m", "_Measures")],
    )


def table_visual(
    vid: str, x: int, y: int, w: int, h: int, order: int,
    columns: list[tuple[str, str]],
) -> dict[str, Any]:
    aliases: dict[str, str] = {}
    sources: list[tuple[str, str]] = []
    selects = []
    refs = []
    for table, column in columns:
        alias = aliases.get(table)
        if alias is None:
            alias = f"t{len(aliases) + 1}"
            aliases[table] = alias
            sources.append((alias, table))
        selects.append(column_select(alias, table, column))
        refs.append({"queryRef": f"{table}.{column}"})
    return visual(vid, "tableEx", x, y, w, h, order, {"Values": refs}, selects, sources)


def page_one() -> list[dict[str, Any]]:
    visuals = [
        header(PAGES[0], "Validated transactional performance: revenue, orders and customers."),
        card("Net Revenue", "card_net_revenue", 20, 85, 2),
        card("Gross Sales", "card_gross_sales", 330, 85, 3),
        card("Total Orders", "card_total_orders", 640, 85, 4),
        card("Total Customers", "card_total_customers", 950, 85, 5),
        card("Net Revenue per Order", "card_net_per_order", 20, 220, 6),
        card("Units Sold", "card_units_sold", 330, 220, 7),
        card("Transaction Lines", "card_transaction_lines", 640, 220, 8),
    ]
    visuals.append(
        chart("chart_revenue_by_year", "clusteredColumnChart", "dim_date", "calendar_year", "Net Revenue", 20, 355, 600, 300, 9)
    )
    visuals.append(
        table_visual(
            "table_country_revenue", 640, 355, 620, 300, 10,
            [("dim_geography", "country"), ("_Measures", "Net Revenue")],
        )
    )
    # Table visual measures are intentionally not included as a raw column.
    visuals[-1] = chart(
        "chart_revenue_by_country", "clusteredBarChart",
        "dim_geography", "country", "Net Revenue", 640, 355, 620, 300, 10,
    )
    return visuals


def page_two() -> list[dict[str, Any]]:
    return [
        header(PAGES[1], "Recognised revenue and sales distribution by geography."),
        chart("chart_country_revenue", "clusteredBarChart", "dim_geography", "country", "Net Revenue", 20, 90, 600, 540, 2),
        chart("chart_continent_revenue", "donutChart", "dim_geography", "continent", "Net Revenue", 640, 90, 620, 540, 3),
    ]


def page_three() -> list[dict[str, Any]]:
    return [
        header(PAGES[2], "Customer cohort profile and transaction classification."),
        card("Cancellation Lines", "card_cancellations", 20, 85, 2),
        card("Unlinked Negative Lines", "card_unlinked_negative", 330, 85, 3),
        card("Confirmed Return Lines", "card_confirmed_returns", 640, 85, 4),
        card("Confirmed Return Value", "card_return_value", 950, 85, 5),
        chart("chart_customers_by_cohort_year", "clusteredColumnChart", "dim_customer_cohort", "cohort_year", "Total Customers", 20, 230, 600, 380, 6),
        chart("chart_transactions_by_type", "donutChart", "fact_actuals", "transaction_type", "Transaction Lines", 640, 230, 620, 380, 7),
    ]


def section(index: int, display_name: str, visuals: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": index,
        "name": f"ReportSection{index + 1}",
        "displayName": display_name,
        "filters": "[]",
        "ordinal": index,
        "visualContainers": visuals,
        "config": "{}",
        "displayOption": 1,
        "width": PAGE_WIDTH,
        "height": PAGE_HEIGHT,
    }


def backup_existing(path: Path, stamp: str) -> None:
    if path.exists():
        backup = path.with_name(f"{path.name}.backup-{stamp}")
        if backup.exists():
            raise FileExistsError(f"Backup destination already exists: {backup}")
        shutil.copytree(path, backup)
        shutil.rmtree(path)


def run_scaffold_pbip() -> dict[str, Any]:
    if hasattr(config, "create_project_directories"):
        config.create_project_directories()
    elif hasattr(config, "ensure_directories"):
        config.ensure_directories()

    base_dir = Path(getattr(config, "BASE_DIR", PROJECT_ROOT))
    root = Path(getattr(config, "PBIP_DIR", base_dir / "pbip"))
    name = getattr(config, "PBIP_PROJECT_NAME", "automated_executive_kpi___board_reporting_engine")
    db_host = getattr(config, "DB_HOST", getattr(config, "MYSQL_HOST", "localhost"))
    db_port = int(getattr(config, "DB_PORT", getattr(config, "MYSQL_PORT", 3306)))
    db_name = getattr(config, "DB_NAME", getattr(config, "MYSQL_DATABASE", "exec_board_reporting"))

    model_dir = root / f"{name}.SemanticModel"
    report_dir = root / f"{name}.Report"
    definition = model_dir / "definition"

    root.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    backup_existing(model_dir, stamp)
    backup_existing(report_dir, stamp)

    mysql_server = f"{db_host}:{db_port}" if db_port != 3306 else db_host

    pbip_file = root / f"{name}.pbip"
    if pbip_file.exists():
        pbip_backup = pbip_file.with_name(f"{pbip_file.name}.backup-{stamp}")
        shutil.copy2(pbip_file, pbip_backup)

    write_json(pbip_file, {
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{name}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })
    write_json(model_dir / "definition.pbism", {"version": "4.0", "settings": {}})
    write_utf8(definition / "database.tmdl", "database\n\tcompatibilityLevel: 1567")
    write_utf8(definition / "model.tmdl", tmdl_model())
    write_utf8(definition / "relationships.tmdl", tmdl_relationships())

    for table, columns in TABLE_SCHEMAS.items():
        write_utf8(
            definition / "tables" / f"{table}.tmdl",
            build_table_tmdl(table, columns, mysql_server, db_name),
        )
    write_utf8(definition / "tables" / "_Measures.tmdl", tmdl_measures())

    write_json(report_dir / "definition.pbir", {
        "version": "1.0",
        "datasetReference": {"byPath": {"path": f"../{name}.SemanticModel"}, "byConnection": None},
    })

    sections = [
        section(0, PAGES[0], page_one()),
        section(1, PAGES[1], page_two()),
        section(2, PAGES[2], page_three()),
    ]
    report_config = {
        "version": REPORT_VERSION,
        "themeCollection": {"baseTheme": {"name": THEME_NAME, "version": REPORT_VERSION, "type": 2}},
        "activeSectionIndex": 0,
        "defaultDrillFilterOtherVisuals": True,
    }
    write_json(report_dir / "report.json", {
        "config": json.dumps(report_config, separators=(",", ":")),
        "layoutOptimization": 0,
        "sections": sections,
    })

    result = {
        "pbip_file": root / f"{name}.pbip",
        "semantic_model_dir": model_dir,
        "report_dir": report_dir,
        "pages_created": PAGES,
        "visual_count": sum(len(s["visualContainers"]) for s in sections),
        "table_count": len(TABLE_SCHEMAS),
        "backup_suffix": stamp,
    }
    print(
        f"PBIP: {result['pbip_file']}\n"
        f"Pages: {len(PAGES)}\n"
        f"Visuals: {result['visual_count']}\n"
        f"Model tables: {len(TABLE_SCHEMAS)}\n"
        f"Existing generated folders backed up with suffix: {stamp}"
    )
    return result


if __name__ == "__main__":
    run_scaffold_pbip()
