from __future__ import annotations

"""Generate the Automated Executive KPI & Board Reporting Power BI project
from the exec_board_reporting MySQL schema.

Run from the project root with its configured Python environment:
    python src/scaffold_pbip.py

This generator writes under config.PBIP_DIR. It does not connect to MySQL.
"""

import json
import shutil
import sys
import uuid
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
    "Executive KPI & Board Overview",
    "Revenue, Budget & OpEx",
    "Cohort & Monthly Domain Summary",
]

# Primary key columns per dimension table (marked with isKey in TMDL)
DIM_KEYS: dict[str, str] = {
    "dim_date": "month_key",
    "dim_customer_cohort": "customer_id",
    "dim_geography": "country",
}

# Column names and data types matched to exec_board_reporting in MySQL
TABLE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "dim_date": [
        ("month_key", "string"),
        ("month_start", "dateTime"),
        ("year_num", "int64"),
        ("quarter_label", "string"),
        ("prev_month_key", "string"),
        ("prev_year_month_key", "string"),
    ],
    "dim_customer_cohort": [
        ("customer_id", "string"),
        ("cohort_month", "string"),
        ("first_order_date", "dateTime"),
        ("last_order_date", "dateTime"),
        ("total_orders", "int64"),
        ("lifetime_net_revenue", "double"),
    ],
    "dim_geography": [
        ("country", "string"),
        ("region_group", "string"),
    ],
    "fact_actuals": [
        ("fact_id", "int64"),
        ("invoice_id", "string"),
        ("invoice_date", "dateTime"),
        ("month_key", "string"),
        ("country", "string"),
        ("customer_id", "string"),
        ("stock_code", "string"),
        ("description_text", "string"),
        ("quantity", "int64"),
        ("unit_price", "double"),
        ("net_revenue", "double"),
        ("cogs_amount", "double"),
        ("gross_profit", "double"),
        ("is_return", "int64"),
    ],
    "fact_budget_opex": [
        ("budget_id", "int64"),
        ("month_key", "string"),
        ("country", "string"),
        ("budget_revenue", "double"),
        ("budget_gross_margin_pct", "double"),
        ("opex_spend", "double"),
        ("marketing_spend", "double"),
    ],
    "vw_executive_scorecard": [
        ("kpi_code", "string"),
        ("domain_name", "string"),
        ("kpi_name", "string"),
        ("month_key", "string"),
        ("actual_value", "double"),
        ("plan_value", "double"),
        ("variance_pct", "double"),
        ("mom_pct", "double"),
        ("yoy_pct", "double"),
        ("rag_status", "string"),
    ],
    "vw_monthly_domain_summary": [
        ("month_key", "string"),
        ("month_start", "dateTime"),
        ("year_num", "int64"),
        ("quarter_label", "string"),
        ("prev_month_key", "string"),
        ("prev_year_month_key", "string"),
        ("net_revenue", "double"),
        ("budget_revenue", "double"),
        ("rev_variance_amt", "double"),
        ("rev_variance_pct", "double"),
        ("gross_profit", "double"),
        ("budget_gross_profit", "double"),
        ("gross_margin_pct", "double"),
        ("opex_spend", "double"),
        ("marketing_spend", "double"),
        ("operating_ebitda", "double"),
        ("total_orders", "int64"),
        ("return_orders", "int64"),
        ("return_rate_pct", "double"),
        ("return_value", "double"),
        ("active_customers", "int64"),
        ("new_customers", "int64"),
        ("repeat_customers", "int64"),
        ("repeat_customer_share_pct", "double"),
    ],
}


def write_utf8(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.lstrip("\ufeff"), encoding="utf-8", newline="\n")


def write_json(path: Path, payload: Any) -> None:
    write_utf8(path, json.dumps(payload, indent=2, ensure_ascii=False))


def lineage() -> str:
    return str(uuid.uuid4())


def build_table_tmdl(
    name: str,
    columns: list[tuple[str, str]],
    mysql_server: str,
    mysql_database: str,
) -> str:
    key_col = DIM_KEYS.get(name)
    blocks = []
    for col, dtype in columns:
        key_line = "\n\t\tisKey" if col == key_col else ""
        blocks.append(
            f"\tcolumn {col}\n"
            f"\t\tdataType: {dtype}{key_line}\n"
            f"\t\tlineageTag: {lineage()}\n"
            f"\t\tsummarizeBy: none\n"
            f"\t\tsourceColumn: {col}"
        )
    column_text = "\n\n".join(blocks)
    return (
        f"table {name}\n"
        f"\tlineageTag: {lineage()}\n\n"
        f"{column_text}\n\n"
        f"\tpartition {name} = m\n"
        f"\t\tmode: import\n"
        f"\t\tsource =\n"
        f"\t\t\tlet\n"
        f'\t\t\t    Source = MySQL.Database("{mysql_server}", "{mysql_database}"),\n'
        f'\t\t\t    dbo_{name} = Source{{[Schema="{mysql_database}",Item="{name}"]}}[Data]\n'
        f"\t\t\tin\n"
        f"\t\t\t    dbo_{name}\n"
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
    measures = [
        ("Net Revenue", "SUM(fact_actuals[net_revenue])", "#,##0.00"),
        ("Gross Profit", "SUM(fact_actuals[gross_profit])", "#,##0.00"),
        ("Budget Revenue", "SUM(fact_budget_opex[budget_revenue])", "#,##0.00"),
        ("OpEx Spend", "SUM(fact_budget_opex[opex_spend])", "#,##0.00"),
        ("Marketing Spend", "SUM(fact_budget_opex[marketing_spend])", "#,##0.00"),
        ("Revenue Variance ($)", "[Net Revenue] - [Budget Revenue]", "+#,##0.00;-#,##0.00;0.00"),
        ("Revenue Variance (%)", "DIVIDE([Net Revenue] - [Budget Revenue], [Budget Revenue], 0)", "0.0%"),
        ("Total Orders", "SUM(fact_actuals[quantity])", "#,##0"),
        ("Lifetime Net Revenue", "SUM(dim_customer_cohort[lifetime_net_revenue])", "#,##0.00"),
        ("Operating EBITDA", "SUM(vw_monthly_domain_summary[operating_ebitda])", "#,##0.00"),
    ]
    parts = [
        f"\tmeasure '{name}' = {expr}\n\t\tformatString: {fmt}\n\t\tlineageTag: {lineage()}"
        for name, expr, fmt in measures
    ]
    return (
        f"table _Measures\n"
        f"\tlineageTag: {lineage()}\n\n"
        + "\n\n".join(parts)
        + f"\n\n\tcolumn HiddenCol\n"
        f"\t\tdataType: int64\n"
        f"\t\tisHidden\n"
        f"\t\tlineageTag: {lineage()}\n"
        f"\t\tsummarizeBy: none\n"
        f"\t\tsourceColumn: [Value]\n\n"
        f"\tpartition _Measures = calculated\n"
        f"\t\tmode: import\n"
        f"\t\tsource = {{0}}\n"
    )


def tmdl_relationships() -> str:
    rels = [
        ("fact_actuals.month_key", "dim_date.month_key", True),
        ("fact_budget_opex.month_key", "dim_date.month_key", True),
        ("vw_executive_scorecard.month_key", "dim_date.month_key", False),
        ("vw_monthly_domain_summary.month_key", "dim_date.month_key", False),
        ("fact_actuals.country", "dim_geography.country", True),
        ("fact_budget_opex.country", "dim_geography.country", True),
        ("fact_actuals.customer_id", "dim_customer_cohort.customer_id", True),
    ]
    blocks = []
    for a, b, active in rels:
        inactive_line = "\n\tisActive: false" if not active else ""
        blocks.append(f"relationship {lineage()}\n\tfromColumn: {a}\n\ttoColumn: {b}{inactive_line}")
    return "\n\n".join(blocks) + "\n"


def col_select(alias: str, table: str, col: str) -> dict[str, Any]:
    return {"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": col}, "Name": f"{table}.{col}"}


def measure_select(name: str) -> dict[str, Any]:
    return {"Measure": {"Expression": {"SourceRef": {"Source": "m"}}, "Property": name}, "Name": f"_Measures.{name}"}


def visual(
    vid: str, kind: str, x: int, y: int, w: int, h: int, order: int,
    projections: dict[str, Any], selects: list[dict[str, Any]],
    tables: list[tuple[str, str]],
    objects: dict[str, Any] | None = None,
    order_by: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    query: dict[str, Any] = {
        "Version": 2,
        "From": [{"Name": a, "Entity": t, "Type": 0} for a, t in tables],
        "Select": selects,
    }
    if order_by:
        query["OrderBy"] = order_by
    single_visual: dict[str, Any] = {
        "visualType": kind,
        "projections": projections,
        "prototypeQuery": query,
        "drillFilterOtherVisuals": True,
    }
    if objects:
        single_visual["objects"] = objects
    cfg = {
        "name": vid,
        "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": order * 1000, "width": w, "height": h, "tabOrder": order}}],
        "singleVisual": single_visual,
    }
    return {
        "x": x, "y": y, "z": order * 1000, "width": w, "height": h, "tabOrder": order,
        "config": json.dumps(cfg, separators=(",", ":")), "filters": "[]",
    }


def header(title: str, subtitle: str) -> dict[str, Any]:
    cfg = {
        "name": "vis_page_header",
        "layouts": [{"id": 0, "position": {"x": 20, "y": 12, "z": 1000, "width": 1240, "height": 48, "tabOrder": 1}}],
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
        "config": json.dumps(cfg, separators=(",", ":")), "filters": "[]",
    }


def slicer(table: str, col: str, vid: str, x: int, order: int) -> dict[str, Any]:
    q = f"{table}.{col}"
    return visual(
        vid, "slicer", x, 65, 300, 65, order,
        {"Values": [{"queryRef": q, "active": True}]},
        [col_select("s", table, col)],
        [("s", table)],
        objects={"data": [{"properties": {"mode": {"expr": {"Literal": {"Value": "'Dropdown'"}}}}}]},
    )


def card(name: str, vid: str, x: int, order: int) -> dict[str, Any]:
    return visual(
        vid, "card", x, 145, 290, 85, order,
        {"Values": [{"queryRef": f"_Measures.{name}", "active": True}]},
        [measure_select(name)],
        [("m", "_Measures")],
    )


def chart(vid: str, kind: str, table: str, category: str, measure: str, x: int, y: int, w: int, h: int, order: int) -> dict[str, Any]:
    return visual(
        vid, kind, x, y, w, h, order,
        {"Category": [{"queryRef": f"{table}.{category}", "active": True}], "Y": [{"queryRef": f"_Measures.{measure}"}]},
        [col_select("c", table, category), measure_select(measure)],
        [("c", table), ("m", "_Measures")],
        order_by=[{"Direction": 2, "Expression": {"Measure": {"Expression": {"SourceRef": {"Source": "m"}}, "Property": measure}}}],
    )


def table_visual(vid: str, x: int, y: int, w: int, h: int, order: int, columns: list[tuple[str, str]]) -> dict[str, Any]:
    aliases: dict[str, str] = {}
    sources: list[tuple[str, str]] = []
    selects = []
    refs = []
    for tab, col in columns:
        alias = aliases.get(tab)
        if alias is None:
            alias = f"t{len(aliases) + 1}"
            aliases[tab] = alias
            sources.append((alias, tab))
        selects.append(col_select(alias, tab, col))
        refs.append({"queryRef": f"{tab}.{col}"})
    return visual(vid, "tableEx", x, y, w, h, order, {"Values": refs}, selects, sources)


def page_one() -> list[dict[str, Any]]:
    v = [
        header(PAGES[0], "Executive KPI scorecard, net revenue, budget performance, and variance."),
        slicer("dim_date", "month_key", "slicer_month_p1", 20, 2),
        slicer("dim_geography", "country", "slicer_country_p1", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p1", x, i)
        for n, x, i in [
            ("Net Revenue", 20, 4),
            ("Budget Revenue", 335, 5),
            ("Revenue Variance ($)", 650, 6),
            ("Gross Profit", 965, 7),
        ]
    ]
    v += [
        chart("chart_rev_by_country", "clusteredBarChart", "dim_geography", "country", "Net Revenue", 20, 245, 600, 245, 8),
        chart("chart_rev_by_region", "donutChart", "dim_geography", "region_group", "Net Revenue", 640, 245, 620, 245, 9),
        table_visual(
            "table_exec_scorecard", 20, 505, 1240, 190, 10,
            [("vw_executive_scorecard", c) for c in ["kpi_code", "domain_name", "kpi_name", "month_key", "actual_value", "plan_value", "variance_pct", "rag_status"]],
        ),
    ]
    return v


def page_two() -> list[dict[str, Any]]:
    v = [
        header(PAGES[1], "Monitor revenue vs. budget alongside OpEx and marketing spend."),
        slicer("dim_date", "month_key", "slicer_month_p2", 20, 2),
        slicer("dim_geography", "country", "slicer_country_p2", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p2", x, i)
        for n, x, i in [
            ("OpEx Spend", 20, 4),
            ("Marketing Spend", 425, 5),
            ("Revenue Variance (%)", 830, 6),
        ]
    ]
    v += [
        chart("chart_opex_by_country", "clusteredBarChart", "dim_geography", "country", "OpEx Spend", 20, 245, 600, 245, 7),
        chart("chart_mktg_by_quarter", "donutChart", "dim_date", "quarter_label", "Marketing Spend", 640, 245, 620, 245, 8),
        table_visual(
            "table_budget_opex", 20, 505, 1240, 190, 9,
            [("fact_budget_opex", c) for c in ["budget_id", "month_key", "country", "budget_revenue", "budget_gross_margin_pct", "opex_spend", "marketing_spend"]],
        ),
    ]
    return v


def page_three() -> list[dict[str, Any]]:
    v = [
        header(PAGES[2], "Monthly domain summary, EBITDA, and customer cohort performance."),
        slicer("dim_date", "month_key", "slicer_month_p3", 20, 2),
        slicer("dim_customer_cohort", "cohort_month", "slicer_cohort_p3", 340, 3),
    ]
    v += [
        card(n, f"card_{i}_p3", x, i)
        for n, x, i in [
            ("Operating EBITDA", 20, 4),
            ("Lifetime Net Revenue", 425, 5),
            ("Total Orders", 830, 6),
        ]
    ]
    v += [
        chart("chart_ltv_by_cohort", "clusteredBarChart", "dim_customer_cohort", "cohort_month", "Lifetime Net Revenue", 20, 245, 600, 245, 7),
        chart("chart_ebitda_by_quarter", "donutChart", "vw_monthly_domain_summary", "quarter_label", "Operating EBITDA", 640, 245, 620, 245, 8),
        table_visual(
            "table_monthly_domain_summary", 20, 505, 1240, 190, 9,
            [("vw_monthly_domain_summary", c) for c in ["month_key", "quarter_label", "net_revenue", "budget_revenue", "rev_variance_amt", "gross_margin_pct", "operating_ebitda", "active_customers"]],
        ),
    ]
    return v


def section(i: int, name: str, visuals: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": i, "name": f"ReportSection{i + 1}", "displayName": name, "filters": "[]", "ordinal": i,
        "visualContainers": visuals, "config": "{}", "displayOption": 1, "width": PAGE_WIDTH, "height": PAGE_HEIGHT,
    }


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
    # Replace only the generator-owned model and report directories.
    for target in (model_dir, report_dir):
        if target.exists():
            shutil.rmtree(target)
    root.mkdir(parents=True, exist_ok=True)

    mysql_server = f"{db_host}:{db_port}" if db_port != 3306 else db_host

    write_json(root / f"{name}.pbip", {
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
    }
    print(f"PBIP: {result['pbip_file']}\nPages: {len(PAGES)}\nVisuals: {result['visual_count']}\nMySQL tables/views: {len(TABLE_SCHEMAS)}")
    return result


if __name__ == "__main__":
    run_scaffold_pbip()