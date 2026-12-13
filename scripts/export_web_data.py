"""Export dbt/DuckDB marts and EPR configuration into compact static JSON files."""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import date, datetime
import json
from pathlib import Path
import sys
from typing import Any, Dict, List

import duckdb
import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from packagingco_insights.analysis.epr_economics import (
    KG_TO_LB,
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    calculate_portfolio_epr_exposure,
    compare_packaging_swap,
    compute_breakeven_freight_radius,
    simulate_material_migration,
)

DEFAULT_DB_PATH = REPO_ROOT / "ecometrics" / "portfolio.duckdb"
DEFAULT_OUT_DIR = REPO_ROOT / "web" / "public" / "data"

FINANCE_COLS = [
    "date",
    "year",
    "month",
    "quarter",
    "product_line",
    "region",
    "customer_segment",
    "customer_tier",
    "market_type",
    "total_units_sold",
    "total_revenue",
    "total_cost_of_goods",
    "total_operating_cost",
    "total_profit_margin",
    "total_weight_kg",
    "total_volume_liters",
    "total_transactions",
    "overall_profit_margin_pct",
    "sustainable_product_rate_pct",
]

ESG_COLS = [
    "date",
    "year",
    "month",
    "quarter",
    "product_line",
    "facility",
    "facility_region",
    "total_batch_size",
    "total_emissions_kg_co2",
    "total_energy_consumption_kwh",
    "total_water_usage_liters",
    "total_water_recycled_liters",
    "total_waste_generated_kg",
    "avg_recycled_material_pct",
    "avg_virgin_material_pct",
    "avg_recycling_rate_pct",
    "avg_renewable_energy_pct",
    "avg_efficiency_rating",
    "avg_quality_score",
    "avg_defect_rate_pct",
    "overall_water_recycling_pct",
    "sustainability_score",
]

SUPPLY_CHAIN_COLS = [
    "date",
    "month_start",
    "supplier",
    "order_id",
    "order_quantity",
    "order_value",
    "unit_cost",
    "on_time_delivery",
    "delivery_variance_days",
    "actual_delivery_days",
    "expected_delivery_days",
    "quality_issues",
    "defect_quantity",
    "defect_rate_pct",
    "supplier_reliability",
    "sustainability_rating",
    "delivery_performance",
    "quality_status",
    "sustainability_category",
]


def _json_safe_value(val: Any, float_digits: int = 4) -> Any:
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return None
    if isinstance(val, (pd.Timestamp, datetime, date)):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, (np.integer,)):
        return int(val)
    if isinstance(val, (np.floating, float)):
        return round(float(val), float_digits)
    if isinstance(val, (np.bool_, bool)):
        return bool(val)
    if pd.isna(val):
        return None
    return val


def _df_to_records(df: pd.DataFrame, float_digits: int = 4) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    cols = list(df.columns)
    for row in df.itertuples(index=False, name=None):
        records.append(
            {
                col: _json_safe_value(val, float_digits=float_digits)
                for col, val in zip(cols, row)
            }
        )
    return records


def _write_json(path: Path, payload: Any, compact: bool = True) -> None:
    if compact:
        text = json.dumps(payload, separators=(",", ":"), allow_nan=False)
    else:
        text = json.dumps(payload, indent=2, allow_nan=False)
    path.write_text(text, encoding="utf-8")


def export_web_data(
    db_path: Path = DEFAULT_DB_PATH,
    out_dir: Path = DEFAULT_OUT_DIR,
) -> Dict[str, Any]:
    """Export compact static JSON datasets and parity vectors for the web client."""
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB database not found: {db_path}")

    out_dir.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        fin_df = conn.execute(
            f"SELECT {', '.join(FINANCE_COLS)} FROM fact_financial_monthly ORDER BY date, product_line, region, customer_segment"
        ).fetchdf()
        esg_df = conn.execute(
            f"SELECT {', '.join(ESG_COLS)} FROM fact_esg_monthly ORDER BY date, product_line, facility"
        ).fetchdf()
        sc_df = conn.execute(
            f"SELECT {', '.join(SUPPLY_CHAIN_COLS)} FROM stg_supply_chain_data ORDER BY date, supplier, order_id"
        ).fetchdf()

        table_names = [
            row[0] for row in conn.execute("SHOW TABLES").fetchall()
        ]
        catalog_tables: List[Dict[str, Any]] = []
        for tbl in sorted(table_names):
            row_count = int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            desc_df = conn.execute(f"DESCRIBE {tbl}").fetchdf()
            sample_df = conn.execute(f"SELECT * FROM {tbl} LIMIT 8").fetchdf()
            col_meta: List[Dict[str, Any]] = []
            for col_row in desc_df.itertuples(index=False):
                col_name = str(col_row.column_name)
                col_type = str(col_row.column_type)
                null_cnt = int(
                    conn.execute(
                        f'SELECT COUNT(*) FROM {tbl} WHERE "{col_name}" IS NULL'
                    ).fetchone()[0]
                )
                null_pct = round((null_cnt / row_count * 100.0), 2) if row_count > 0 else 0.0
                col_meta.append(
                    {
                        "name": col_name,
                        "type": col_type,
                        "null_count": null_cnt,
                        "null_pct": null_pct,
                    }
                )
            catalog_tables.append(
                {
                    "name": tbl,
                    "row_count": row_count,
                    "column_count": len(col_meta),
                    "columns": col_meta,
                    "sample_rows": _df_to_records(sample_df, float_digits=4),
                }
            )
    finally:
        conn.close()

    fin_records = _df_to_records(fin_df, float_digits=4)
    esg_records = _df_to_records(esg_df, float_digits=4)
    sc_records = _df_to_records(sc_df, float_digits=4)

    _write_json(out_dir / "finance.json", fin_records)
    _write_json(out_dir / "esg.json", esg_records)
    _write_json(out_dir / "supply_chain.json", sc_records)

    epr_config = {
        "kg_to_lb": KG_TO_LB,
        "schedules": {k: asdict(v) for k, v in PUBLIC_EPR_SCHEDULES.items()},
        "archetypes": {k: asdict(v) for k, v in PACKAGING_ARCHETYPES.items()},
    }
    _write_json(out_dir / "epr_config.json", epr_config, compact=False)

    catalog_payload = {
        "database": "portfolio.duckdb",
        "table_count": len(catalog_tables),
        "tables": catalog_tables,
    }
    _write_json(out_dir / "catalog.json", catalog_payload)

    # Compute exact golden parity vectors from rounded JSON inputs so TS & Python match 1:1
    fin_for_parity = pd.DataFrame(fin_records)
    esg_for_parity = pd.DataFrame(esg_records)

    exp_ca = calculate_portfolio_epr_exposure(
        fin_for_parity, esg_for_parity, jurisdiction="california_2027", apply_eco_modulation=True
    )
    exp_or = calculate_portfolio_epr_exposure(
        fin_for_parity, esg_for_parity, jurisdiction="oregon_2027", apply_eco_modulation=True
    )
    exp_co = calculate_portfolio_epr_exposure(
        fin_for_parity, esg_for_parity, jurisdiction="colorado_2027", apply_eco_modulation=True
    )
    inc = PACKAGING_ARCHETYPES["rigid_foam_shipper"]
    alt = PACKAGING_ARCHETYPES["nestable_fiber_shipper"]
    swap_600 = compare_packaging_swap(
        inc,
        alt,
        freight_distance_miles=600.0,
        freight_rate_per_mile_usd=3.25,
        annual_units=1_000_000,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
        carbon_price_per_tonne_usd=0.0,
    )
    breakeven = compute_breakeven_freight_radius(
        inc,
        alt,
        freight_rate_per_mile_usd=3.25,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
    )
    mig_50 = simulate_material_migration(
        finance_df=fin_for_parity,
        esg_df=esg_for_parity,
        source_product_line="Plastic Containers",
        target_product_line="Paper Packaging",
        migration_pct=50.0,
        bom_cost_delta_pct=6.0,
        weight_ratio=1.05,
        freight_cube_savings_pct_of_opex=4.0,
        emissions_reduction_pct=40.0,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
        covered_share=1.0,
    )

    parity_payload = {
        "exposure_california_2027": _df_to_records(exp_ca, float_digits=8),
        "exposure_oregon_2027": _df_to_records(exp_or, float_digits=8),
        "exposure_colorado_2027": _df_to_records(exp_co, float_digits=8),
        "swap_foam_to_fiber_600mi": swap_600,
        "breakeven_foam_to_fiber": breakeven,
        "migration_plastic_to_paper_50pct": {
            "metrics": mig_50["metrics"],
            "summary_table": mig_50["summary_table"].to_dict(orient="records"),
        },
    }
    _write_json(out_dir / "parity_vectors.json", parity_payload, compact=False)

    return {
        "finance_rows": len(fin_records),
        "esg_rows": len(esg_records),
        "supply_chain_rows": len(sc_records),
        "catalog_tables": len(catalog_tables),
        "out_dir": str(out_dir),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args()
    summary = export_web_data(db_path=args.db, out_dir=args.out)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
