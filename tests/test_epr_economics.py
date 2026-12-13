"""Tests for Statutory US EPR exposure, landed TCO, and migration simulation."""

from __future__ import annotations

from pathlib import Path
import py_compile

import duckdb
import pandas as pd
import pytest

from src.packagingco_insights.analysis.epr_economics import (
    KG_TO_LB,
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    PackagingFormatSpec,
    build_2d_tco_sensitivity_grid,
    build_distance_sensitivity_curve,
    calculate_portfolio_epr_exposure,
    compare_packaging_swap,
    compute_breakeven_freight_radius,
    compute_eco_modulation_factor,
    evaluate_format_tco,
    simulate_material_migration,
)


def _sample_portfolio_finance() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "product_line": "Paper Packaging",
                "total_weight_kg": 1000.0,
                "total_revenue": 25000.0,
                "total_cost_of_goods": 14000.0,
                "total_operating_cost": 5000.0,
                "total_profit_margin": 6000.0,
            },
            {
                "product_line": "Plastic Containers",
                "total_weight_kg": 1000.0,
                "total_revenue": 20000.0,
                "total_cost_of_goods": 11000.0,
                "total_operating_cost": 4500.0,
                "total_profit_margin": 4500.0,
            },
            {
                "product_line": "Zero Revenue Line",
                "total_weight_kg": 100.0,
                "total_revenue": 0.0,
                "total_cost_of_goods": 0.0,
                "total_operating_cost": 0.0,
                "total_profit_margin": 0.0,
            },
        ]
    )


def _sample_portfolio_esg() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "product_line": "Paper Packaging",
                "avg_recycled_material_pct": 80.0,
                "avg_recycling_rate_pct": 85.0,
                "total_emissions_kg_co2": 2000.0,
            },
            {
                "product_line": "Plastic Containers",
                "avg_recycled_material_pct": 20.0,
                "avg_recycling_rate_pct": 35.0,
                "total_emissions_kg_co2": 5000.0,
            },
        ]
    )


def test_public_schedules_and_multi_state_blend():
    assert set(PUBLIC_EPR_SCHEDULES.keys()) == {
        "california_2027",
        "colorado_2027",
        "oregon_2027",
        "oregon_2027_base",
        "washington_2027_early",
        "multi_state_us_mix",
    }
    ca = PUBLIC_EPR_SCHEDULES["california_2027"].base_rates_per_lb
    co = PUBLIC_EPR_SCHEDULES["colorado_2027"].base_rates_per_lb
    or_base = PUBLIC_EPR_SCHEDULES["oregon_2027_base"].base_rates_per_lb
    mix = PUBLIC_EPR_SCHEDULES["multi_state_us_mix"].base_rates_per_lb

    assert "Polycoated Paperboard (Plastic-Lined)" in ca
    for cat in ca:
        expected = round(0.7940 * ca[cat] + 0.1200 * co[cat] + 0.0860 * or_base[cat], 4)
        assert mix[cat] == pytest.approx(expected, rel=1e-9)


def test_eco_modulation_factor_boundaries_and_clamping():
    # Low PCR (<=30%) + high recycling (>=50%) -> neutral 1.0
    assert compute_eco_modulation_factor(30.0, 50.0) == pytest.approx(1.0)
    assert compute_eco_modulation_factor(10.0, 80.0) == pytest.approx(1.0)

    # High PCR (>=80%) + high recycling -> max bonus (1 - 0.15 = 0.85)
    assert compute_eco_modulation_factor(80.0, 75.0) == pytest.approx(0.85)
    assert compute_eco_modulation_factor(100.0, 90.0) == pytest.approx(0.85)

    # Low PCR + low recycling (<50%) -> malus (1 + 0.10 = 1.10)
    assert compute_eco_modulation_factor(20.0, 49.9) == pytest.approx(1.10)

    # Mid PCR (55% -> halfway bonus 0.075) + low recycling -> 1 - 0.075 + 0.10 = 1.025
    assert compute_eco_modulation_factor(55.0, 40.0) == pytest.approx(1.025)

    # Clamped within [0.75, 1.25] even for extreme parameters
    assert compute_eco_modulation_factor(100.0, 90.0, pcr_bonus_max=0.60) == pytest.approx(0.75)
    assert compute_eco_modulation_factor(0.0, 10.0, low_recyclability_malus=0.50) == pytest.approx(1.25)


def test_calculate_portfolio_epr_exposure_exact_and_safe():
    fin = _sample_portfolio_finance()
    esg = _sample_portfolio_esg()

    df = calculate_portfolio_epr_exposure(
        finance_df=fin,
        esg_df=esg,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
        custom_rates_per_lb={"Plastic Containers": 0.50},
        covered_share=0.5,
    )

    # Zero revenue line handles division safely without NaN/inf
    zero_row = df[df["product_line"] == "Zero Revenue Line"].iloc[0]
    assert zero_row["pre_epr_margin_pct"] == 0.0
    assert zero_row["post_epr_margin_pct"] == 0.0
    assert zero_row["epr_pct_of_revenue"] == 0.0

    plastic = df[df["product_line"] == "Plastic Containers"].iloc[0]
    expected_lb = 1000.0 * KG_TO_LB * 0.5
    assert plastic["covered_weight_lb"] == pytest.approx(expected_lb)
    assert plastic["base_rate_per_lb"] == pytest.approx(0.50)
    assert plastic["eco_mod_factor"] == pytest.approx(1.10)
    assert plastic["net_epr_fee_usd"] == pytest.approx(expected_lb * 0.50 * 1.10)

    paper = df[df["product_line"] == "Paper Packaging"].iloc[0]
    assert paper["eco_mod_factor"] == pytest.approx(0.85)
    assert paper["net_epr_fee_usd"] == pytest.approx(expected_lb * 0.025 * 0.85)

    # Oregon 2027 negative credit on Aluminum Cans (-$0.09/lb) keeps neutral eco_mod_factor = 1.0
    alu_tco = evaluate_format_tco(
        PACKAGING_ARCHETYPES["aluminum_can_standard"],
        freight_distance_miles=300.0,
        jurisdiction="oregon_2027",
        apply_eco_modulation=True,
    )
    assert alu_tco["effective_epr_rate_per_lb"] == pytest.approx(-0.09)

    # California isolates the +$0.29/lb flat plastic surcharge from eco-mod and adds $0.001/component ($1/1k)
    pp_ca = evaluate_format_tco(
        PACKAGING_ARCHETYPES["virgin_pp_container"],
        freight_distance_miles=0.0,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
    )
    pp_spec = PACKAGING_ARCHETYPES["virgin_pp_container"]
    expected_pp_rate = 0.29 + (0.43 - 0.29) * 1.10
    assert pp_ca["effective_epr_rate_per_lb"] == pytest.approx(expected_pp_rate)
    assert pp_ca["epr_per_1k"] == pytest.approx(pp_spec.unit_weight_kg * KG_TO_LB * expected_pp_rate * 1000.0 + 1.0)

    # Colorado final dues include passive modifiers already (no additional double-counting eco-mod)
    co_df = calculate_portfolio_epr_exposure(fin, esg, jurisdiction="colorado_2027", apply_eco_modulation=True)
    assert (co_df["eco_mod_factor"] == 1.0).all()

    # Negative custom rates (e.g., reserve credits) are preserved rather than clamped to 0
    neg_df = calculate_portfolio_epr_exposure(
        fin, esg, jurisdiction="california_2027", apply_eco_modulation=True, custom_rates_per_lb={"Aluminum Cans": -0.09}
    )
    assert neg_df[neg_df["product_line"] == "Paper Packaging"]["base_rate_per_lb"].iloc[0] == pytest.approx(0.025)
    alu_custom_tco = evaluate_format_tco(
        PACKAGING_ARCHETYPES["aluminum_can_standard"],
        freight_distance_miles=0.0,
        jurisdiction="california_2027",
        apply_eco_modulation=True,
        custom_rate_per_lb=-0.09,
    )
    assert alu_custom_tco["effective_epr_rate_per_lb"] == pytest.approx(-0.09)


def test_tco_and_breakeven_freight_radius_regimes():
    inc = PACKAGING_ARCHETYPES["rigid_foam_shipper"]
    alt = PACKAGING_ARCHETYPES["nestable_fiber_shipper"]

    res_600 = compare_packaging_swap(inc, alt, freight_distance_miles=600.0, annual_units=1_000_000)
    assert res_600["incumbent"]["freight_per_1k"] > res_600["alternative"]["freight_per_1k"]
    assert res_600["co2e_reduction_pct"] > 0.0

    # Regime 1: Cheaper at origin (high EPR/BOM savings overcome any gap even at 0 mi)
    inc_expensive_epr = PackagingFormatSpec(
        name="High-EPR Foam",
        material_category="EPS Foam / Non-Recyclable Laminate",
        unit_bom_usd=3.00,
        unit_weight_kg=0.50,
        units_per_pallet=50,
    )
    alt_cheap = PACKAGING_ARCHETYPES["nestable_fiber_shipper"]
    be_origin = compute_breakeven_freight_radius(inc_expensive_epr, alt_cheap, jurisdiction="california_2027")
    assert be_origin["status"] == "cheaper_at_origin"
    assert be_origin["breakeven_miles"] == 0.0

    # Regime 2: Exact crossover exists (higher BOM alt with denser palletization overtakes past crossover)
    inc_dense_base = PackagingFormatSpec(
        name="Low-BOM Bulky Incumbent",
        material_category="Paper Packaging",
        unit_bom_usd=1.50,
        unit_weight_kg=0.40,
        units_per_pallet=40,
        recycled_content_pct=30.0,
        recycling_rate_pct=70.0,
    )
    alt_higher_bom_nested = PackagingFormatSpec(
        name="Higher-BOM Nestable Alt",
        material_category="Paper Packaging",
        unit_bom_usd=2.10,
        unit_weight_kg=0.40,
        units_per_pallet=200,
        recycled_content_pct=30.0,
        recycling_rate_pct=70.0,
    )
    be_cross = compute_breakeven_freight_radius(inc_dense_base, alt_higher_bom_nested)
    assert be_cross["status"] == "breakeven_exists"
    miles = be_cross["breakeven_miles"]
    assert miles is not None and miles > 0.0

    at_be = compare_packaging_swap(inc_dense_base, alt_higher_bom_nested, freight_distance_miles=miles)
    assert abs(at_be["net_savings_per_1k"]) < 1e-6

    # Regime 3: No freight breakeven (higher non-freight cost AND worse pallet density)
    alt_worse = PackagingFormatSpec(
        name="More Expensive Less Dense",
        material_category="EPS Foam / Non-Recyclable Laminate",
        unit_bom_usd=3.50,
        unit_weight_kg=0.80,
        units_per_pallet=25,
    )
    be_never = compute_breakeven_freight_radius(inc_dense_base, alt_worse)
    assert be_never["status"] == "no_freight_breakeven"
    assert be_never["breakeven_miles"] is None


def test_sensitivity_curve_and_2d_grid():
    inc = PACKAGING_ARCHETYPES["virgin_pp_container"]
    alt = PACKAGING_ARCHETYPES["pcr_paperboard_container"]

    curve = build_distance_sensitivity_curve(inc, alt, distances_miles=[0, 250, 500])
    assert list(curve["distance_miles"]) == [0.0, 250.0, 500.0]
    assert len(curve) == 3

    grid = build_2d_tco_sensitivity_grid(
        inc, alt, distances_miles=[100, 500, 1000], bom_deltas_usd=[-0.05, 0.0, 0.05]
    )
    assert grid.shape == (3, 3)
    # Cheaper alt BOM (-0.05) should yield strictly greater savings than +0.05 at same distance
    assert grid.loc[-0.05, 500.0] > grid.loc[0.05, 500.0]


def test_simulate_material_migration_zero_and_full():
    fin = _sample_portfolio_finance()
    esg = _sample_portfolio_esg()

    zero_mig = simulate_material_migration(
        finance_df=fin,
        esg_df=esg,
        migration_pct=0.0,
        jurisdiction="california_2027",
    )
    for key in [
        "epr_fee_delta_usd",
        "cogs_delta_usd",
        "opex_delta_usd",
        "net_ebitda_delta_usd",
        "emissions_delta_kg_co2",
    ]:
        assert zero_mig["metrics"][key] == pytest.approx(0.0, abs=1e-9)

    full_mig = simulate_material_migration(
        finance_df=fin,
        esg_df=esg,
        source_product_line="Plastic Containers",
        target_product_line="Paper Packaging",
        migration_pct=100.0,
        emissions_reduction_pct=40.0,
        jurisdiction="california_2027",
    )
    by_line = full_mig["by_product_line"]
    src_post = by_line[by_line["product_line"] == "Plastic Containers"].iloc[0]
    tgt_post = by_line[by_line["product_line"] == "Paper Packaging"].iloc[0]
    assert src_post["total_revenue"] == pytest.approx(0.0, abs=1e-9)
    assert tgt_post["total_revenue"] == pytest.approx(45000.0, abs=1e-9)
    assert src_post["post_migration_epr_fee_usd"] == pytest.approx(0.0, abs=1e-9)
    assert full_mig["metrics"]["post_migration_epr_fee_usd"] < full_mig["metrics"]["baseline_epr_fee_usd"]
    assert full_mig["metrics"]["emissions_delta_kg_co2"] < 0.0


def test_duckdb_integration_and_streamlit_py_compile():
    root = Path(__file__).resolve().parent.parent
    db_path = root / "ecometrics" / "portfolio.duckdb"
    assert db_path.exists()

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        fin_df = conn.execute("SELECT * FROM fact_financial_monthly").fetchdf()
        esg_df = conn.execute("SELECT * FROM fact_esg_monthly").fetchdf()
    finally:
        conn.close()

    assert not fin_df.empty and not esg_df.empty
    exposure = calculate_portfolio_epr_exposure(fin_df, esg_df, jurisdiction="california_2027")
    assert len(exposure) == fin_df["product_line"].nunique()
    assert exposure["net_epr_fee_usd"].sum() > 0.0

    mig = simulate_material_migration(fin_df, esg_df, migration_pct=50.0, jurisdiction="colorado_2027")
    assert mig["metrics"]["epr_fee_delta_usd"] < 0.0

    app_files = [
        root / "ecometrics" / "Home.py",
        root / "ecometrics" / "data_connector.py",
        *sorted((root / "ecometrics" / "pages").glob("*.py")),
    ]
    for path in app_files:
        py_compile.compile(str(path), doraise=True)


def test_export_web_data_bundle(tmp_path):
    from scripts.export_web_data import export_web_data

    summary = export_web_data(out_dir=tmp_path)
    assert summary["finance_rows"] == 1200
    assert summary["esg_rows"] == 180
    assert summary["supply_chain_rows"] == 326
    assert summary["catalog_tables"] == 15
    for fname in (
        "finance.json",
        "esg.json",
        "supply_chain.json",
        "epr_config.json",
        "catalog.json",
        "parity_vectors.json",
    ):
        assert (tmp_path / fname).exists()
