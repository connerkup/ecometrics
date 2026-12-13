"""Offline verification tests for committed real datasets and CPG EPR benchmark math."""

from __future__ import annotations

from dataclasses import replace
import json
import math
from pathlib import Path

import pytest

from packagingco_insights.analysis.epr_economics import (
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    compare_packaging_swap,
)

from packagingco_insights.analysis.political_economy import (
    compute_cpg_real_decoupling_panel,
    compute_externality_ledger,
    compute_mrf_macro_correlations,
)
from packagingco_insights.analysis.real_benchmarks import calculate_cpg_epr_exposure

REPO_ROOT = Path(__file__).resolve().parent.parent
REAL_DIR = REPO_ROOT / "web" / "public" / "data" / "real"


def _assert_no_nan(obj: object) -> None:
    if isinstance(obj, float):
        assert not math.isnan(obj) and not math.isinf(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            _assert_no_nan(v)
    elif isinstance(obj, list):
        for v in obj:
            _assert_no_nan(v)


def test_real_datasets_integrity_and_bounds() -> None:
    emf = json.loads((REAL_DIR / "emf_cpg.json").read_text(encoding="utf-8"))
    sec = json.loads((REAL_DIR / "sec_financials.json").read_text(encoding="utf-8"))
    epa = json.loads((REAL_DIR / "epa_facilities.json").read_text(encoding="utf-8"))
    rates = json.loads((REAL_DIR / "resin_epr_rates.json").read_text(encoding="utf-8"))
    caa = json.loads((REAL_DIR / "caa_epr_schedules.json").read_text(encoding="utf-8"))
    catalog = json.loads((REAL_DIR / "sources_catalog.json").read_text(encoding="utf-8"))

    for payload in (emf, sec, epa, rates, caa, catalog):
        _assert_no_nan(payload)

    assert emf["company_count"] >= 60
    assert sec["company_count"] >= 20
    assert epa["facility_count"] == 305
    assert all(f["fossil_co2e_mt"] > 0 or f["biogenic_co2_mt"] > 0 for f in epa["facilities"])
    emf_by_t = {c["ticker"]: c for c in emf["companies"] if c.get("ticker")}
    assert "MKC" in emf_by_t and "COTY" in emf_by_t
    assert emf_by_t["MDLZ"]["latest_d4r_pct"] == 87.2
    assert emf_by_t["SBUX"]["latest_d4r_pct"] == 74.7
    assert emf_by_t["KO"]["latest_recyclable_pct"] == 99.94
    assert epa["latest_year"] == 2023
    assert catalog["table_count"] == 13
    assert len(catalog["sources"]) == 11
    assert caa["total_published_line_items"] == 226
    assert caa["schedules"]["california_2027"]["row_count"] == 95
    assert caa["schedules"]["colorado_2027"]["row_count"] == 61
    assert caa["schedules"]["oregon_2027"]["row_count"] == 62
    assert caa["schedules"]["washington_2027_early"]["row_count"] == 8
    assert len(caa["enacted_states"]) == 7
    assert len(caa["cross_state_canonical_formats"]) == 11

    # Verify SEC cohorts have both converters and CPGs with FY2025 revenue
    cohorts = {c["cohort"] for c in sec["companies"]}
    assert cohorts == {"converter", "cpg"}
    for c in sec["companies"]:
        lat = c["annuals"][-1]
        assert lat["revenue_usd"] and lat["revenue_usd"] > 0
        assert lat["operating_income_usd"] is not None

    # Verify EPA tracks fossil and biogenic CO2 separately
    paper_rows = [f for f in epa["facilities"] if "Paper" in f["sector_label"]]
    assert any(f["biogenic_co2_mt"] > 0 for f in paper_rows)


def test_calculate_cpg_epr_exposure_monotonic_and_resin_aware() -> None:
    emf = json.loads((REAL_DIR / "emf_cpg.json").read_text(encoding="utf-8"))
    sec = json.loads((REAL_DIR / "sec_financials.json").read_text(encoding="utf-8"))
    rates = json.loads((REAL_DIR / "resin_epr_rates.json").read_text(encoding="utf-8"))

    res_30 = calculate_cpg_epr_exposure(
        emf["companies"], sec["companies"], rates, "california_2027", 30.0, True, True
    )
    res_60 = calculate_cpg_epr_exposure(
        emf["companies"], sec["companies"], rates, "california_2027", 60.0, True, True
    )
    by_name_30 = {r["company_name"]: r for r in res_30}
    by_name_60 = {r["company_name"]: r for r in res_60}

    ko_30 = by_name_30["The Coca-Cola Company"]
    ko_60 = by_name_60["The Coca-Cola Company"]
    assert ko_30["ticker"] == "KO"
    assert ko_30["method"] == "17-Resin Mix"
    # Coca-Cola is ~99.94% PET bottles ($0.41/lb in CA 2027); <30% PCR keeps neutral eco-mod = 1.0
    assert 0.40 <= ko_30["weighted_base_rate_per_lb"] <= 0.42
    assert ko_30["effective_rate_per_lb"] == pytest.approx(ko_30["weighted_base_rate_per_lb"], abs=1e-4)
    assert abs(ko_60["modeled_epr_fee_usd"] - 2.0 * ko_30["modeled_epr_fee_usd"]) < 5.0
    # Verify high-PCR CA companies only modulate the base portion above $0.29/lb (never discounting PPMF+Reuse)
    modulated_ca = [r for r in res_30 if r["eco_mod_factor"] < 0.99]
    assert len(modulated_ca) > 0
    for r in modulated_ca:
        assert r["effective_rate_per_lb"] > 0.29
        assert r["eco_mod_factor"] > 0.85  # Strictly closer to 1.0 than unisolated 0.85 floor

    # Walmart EMF weight is 2022 -> matches SEC FY2022 financials rather than FY2025
    wmt_30 = by_name_30["Walmart Inc."]
    assert wmt_30["latest_year"] == 2022
    assert wmt_30["fiscal_year"] == 2022

    # Mondelez does not disclose 17-resin breakdown -> CA Blended fallback ($0.46/lb)
    mdlz = by_name_30["Mondelez International"]
    assert mdlz["ticker"] == "MDLZ"
    assert mdlz["method"] == "Blended Plastic"
    assert mdlz["weighted_base_rate_per_lb"] == 0.46

    # Verify Colorado 2027 film penalty creates >3x spread and no double-counting eco-mod
    co_30 = {
        r["ticker"]: r
        for r in calculate_cpg_epr_exposure(
            emf["companies"], sec["companies"], rates, "colorado_2027", 30.0, True, True
        )
        if r.get("ticker")
    }
    assert 0.17 <= co_30["KO"]["weighted_base_rate_per_lb"] <= 0.19
    assert co_30["KO"]["eco_mod_factor"] == 1.0
    assert co_30["TGT"]["weighted_base_rate_per_lb"] > 3.0 * co_30["KO"]["weighted_base_rate_per_lb"]


def test_downstream_datasets_integrity_and_bounds() -> None:
    fate = json.loads((REAL_DIR / "epa_packaging_fate.json").read_text(encoding="utf-8"))
    econ = json.loads((REAL_DIR / "downstream_economics.json").read_text(encoding="utf-8"))

    _assert_no_nan(fate)
    _assert_no_nan(econ)

    # EPA SMM 1960-2018 Containers & Packaging checks
    assert len(fate["materials"]) == 8
    assert len(fate["years"]) == 10
    assert fate["years"][0] == 1960 and fate["years"][-1] == 2018
    mats = {m["key"]: m for m in fate["materials"]}
    assert mats["total_cp"]["by_year"][-1]["generated_kt"] == 82220.0
    assert mats["total_cp"]["by_year"][-1]["landfilled_kt"] == 30470.0
    assert mats["plastic"]["by_year"][-1]["landfilled_kt"] == 10090.0
    assert mats["paper_paperboard"]["by_year"][-1]["landfilled_kt"] == 6440.0
    assert mats["plastic"]["by_year"][-1]["landfilled_kt"] > mats["paper_paperboard"]["by_year"][-1]["landfilled_kt"]
    assert mats["paper_paperboard"]["summary"]["recycling_rate_2018_pct"] > 80.0

    # EPA WARM v16 official factor checks
    warm_rows = {r["material"]: r for r in econ["epa_warm_v16"]["materials"]}
    for req in ("Corrugated Containers", "Aluminum Cans", "Glass", "PET", "HDPE", "LDPE", "PP", "PS"):
        assert req in warm_rows
    assert warm_rows["Aluminum Cans"]["ghg_mtco2e_per_short_ton"]["recycling"] < -8.0
    assert warm_rows["Corrugated Containers"]["ghg_mtco2e_per_short_ton"]["recycling"] < -2.5
    assert warm_rows["PET"]["ghg_mtco2e_per_short_ton"]["recycling"] < -0.8
    for p in ("PET", "HDPE", "LDPE", "PP", "PS"):
        lf = warm_rows[p]["ghg_mtco2e_per_short_ton"]["landfilling"]
        assert lf is not None and 0.0 <= lf <= 0.1

    # EPA GHGRP Sector 2 (Waste / MSW Landfills) checks
    ghgrp = econ["epa_ghgrp_waste"]
    assert ghgrp["years"] == [2019, 2020, 2021, 2022, 2023]
    msw_2023 = next(
        r for r in ghgrp["yearly_by_subsector"] if r["year"] == 2023 and r["subsector_id"] == 22
    )
    assert msw_2023["non_biogenic_total_mt"] > 75_000_000
    assert msw_2023["facility_count"] >= 1300
    assert len(ghgrp["top_municipal_landfills_2023"]) == 20
    assert all(f["facility_name"] for f in ghgrp["top_municipal_landfills_2023"])

    # SEC EDGAR public waste operators checks
    waste_cos = {c["ticker"]: c for c in econ["sec_waste_operators"]["companies"]}
    assert set(waste_cos.keys()) == {"WM", "RSG", "WCN", "CWST"}
    for ticker, c in waste_cos.items():
        lat = c["annuals"][-1]
        assert lat["fiscal_year"] == 2025
        assert lat["revenue_usd"] and lat["revenue_usd"] > 1_000_000_000
        assert lat["operating_margin_pct"] is not None
    assert waste_cos["WM"]["annuals"][-1]["revenue_usd"] > 20_000_000_000

    # Published benchmark checks (NERC, EREF, NREL, TRP)
    bench = econ["published_benchmarks"]
    nerc_q = bench["nerc_mrf_blended_value"]["quarters"]
    assert len(nerc_q) >= 12
    assert all(q["with_residuals_usd_per_ton"] < q["without_residuals_usd_per_ton"] for q in nerc_q)
    assert len(bench["eref_landfill_tipping_fees"]["national_annual"]) >= 7
    nrel = bench["nrel_landfilled_plastics_2022"]
    assert sum(p["landfilled_kt"] for p in nrel["by_polymer"]) == 37719
    trp = bench["trp_residential_capture_2024"]
    assert trp["recycled_pct"] + trp["lost_at_household_pct"] + trp["lost_at_mrf_pct"] == 100.0


def test_macro_and_political_economy_datasets_and_metrics() -> None:
    emf = json.loads((REAL_DIR / "emf_cpg.json").read_text(encoding="utf-8"))
    sec = json.loads((REAL_DIR / "sec_financials.json").read_text(encoding="utf-8"))
    epa_fac = json.loads((REAL_DIR / "epa_facilities.json").read_text(encoding="utf-8"))
    rates = json.loads((REAL_DIR / "resin_epr_rates.json").read_text(encoding="utf-8"))
    econ = json.loads((REAL_DIR / "downstream_economics.json").read_text(encoding="utf-8"))
    macro = json.loads((REAL_DIR / "macro_context.json").read_text(encoding="utf-8"))
    policy = json.loads((REAL_DIR / "political_economy.json").read_text(encoding="utf-8"))
    comp = json.loads((REAL_DIR / "composite_metrics.json").read_text(encoding="utf-8"))

    for payload in (macro, policy, comp):
        _assert_no_nan(payload)

    # World Bank & OWID coverage
    gdp_usa = macro["world_bank"]["real_gdp_2015_usd"]["USA"]
    assert "1960" in gdp_usa and "2024" in gdp_usa
    owid_usa = {r["year"]: r for r in macro["owid_co2"]["USA"]}
    assert 1990 in owid_usa and owid_usa[1990]["consumption_co2_mt"] is not None
    assert 2023 in owid_usa and owid_usa[2023]["consumption_co2_mt"] is not None

    # BLS 20-year coverage (2006-2025) across all 9 series (including sector CPI deflators)
    for sid in (
        "WPU066",
        "WPU0912",
        "WPU091503",
        "WPU0561",
        "CUUR0000SA0",
        "CUUR0000SAF11",
        "CUUR0000SEFV",
        "CUUR0000SACL1E",
        "CUUR0000SEGB",
    ):
        assert sid in macro["bls_series"]
        assert macro["bls_series"][sid]["observation_count"] >= 200
    assert "us_gdp_deflator_2020_base" in macro["world_bank"]

    # Census 2024 population coverage for Bottle Bills (10 states) and EPR (7 states)
    drs = policy["us_deposit_systems"]
    epr = policy["us_state_epr_laws"]
    assert len(drs["states"]) == 10
    assert 25.0 <= drs["us_population_share_pct"] <= 28.0
    assert len(epr["states"]) == 7
    assert 20.0 <= epr["us_population_share_pct"] <= 22.0
    assert {b["state_abbr"] for b in epr["non_epr_comparison_benchmarks"]} == {"TX", "FL", "PA", "OH"}
    assert set(policy["epa_sc_ghg_2023"]["sc_co2_2025_usd_per_mt_by_discount_rate"].keys()) == {"1.5%", "2.0%", "2.5%"}

    # Verify Kronmal ratio-vs-ratio correlations removed & OLS elasticities present in macro decoupling
    for mat_row in comp["macro_decoupling"]["windows"]["1980-2018"]["materials"]:
        assert "r_gen_intensity_vs_us_co2_intensity" not in mat_row
        assert "r_lf_intensity_vs_world_co2_intensity" not in mat_row
        assert mat_row["e_lf_gdp_ols"] is not None

    # Verify normalized metrics directly from political_economy.py
    cpg_panel = compute_cpg_real_decoupling_panel(emf, sec, macro, rates, political_economy=policy)
    brands_only = cpg_panel["consistent_2018_2025"]["brands_and_retailers_only"]
    assert -5.0 <= brands_only["weight_chg_pct"] <= 5.0
    assert brands_only["virgin_chg_pct"] < -10.0

    by_t = {r["ticker"]: r for r in cpg_panel["cpi_deflated_cpg_panel"]}
    assert len(by_t) == 9 and "MKC" in by_t
    for t in ("KO", "SBUX", "TGT"):
        assert by_t[t]["real_cpiu_kg_per_1k_chg_pct"] > 0.0
    for t in ("KO", "SBUX", "MKC"):
        assert by_t[t]["decoupling_sign_flipped_by_sector_cpi"] is True
    assert by_t["TGT"]["decoupling_sign_flipped_by_sector_cpi"] is False
    for t in ("CL", "PEP"):
        assert by_t[t]["real_cpiu_kg_per_1k_chg_pct"] < 0.0

    ext = compute_externality_ledger(sec, epa_fac, econ, policy, macro_context=macro)
    assert len(ext["value_chain_margins"]) == 5
    assert all(m["median_roic_pct"] is not None and m["median_capex_pct_rev"] is not None for m in ext["value_chain_margins"])
    assert ext["upstream_plants"]["matched_converter_facility_count"] == 81
    assert ext["upstream_plants"]["active_facility_count"] == 305
    assert "externality_to_converter_profit_ratio" not in ext["upstream_plants"]
    lf = ext["downstream_landfills"]
    assert 7.0 <= lf["gas_specific_externality_2025_usd_b"] <= 9.5
    assert "externality_to_big3_profit_ratio" not in lf
    assert lf["gas_specific_externality_2025_usd_b"] < lf["naive_gwp100_co2e_externality_usd_b"]
    muni = ext["municipal_and_material_loss"]
    assert 2.5 <= muni["municipal_plastic_tipping_2024_usd_b"] <= 2.7
    assert muni["eref_tip_fee_real_cpiu_chg_2018_2024_pct"] < 0.0

    mrf = compute_mrf_macro_correlations(econ, macro)
    assert mrf["correlations"]["quarter_count"] == 12
    assert mrf["correlations"]["diff_pair_count_ex_2023_gap"] == 10
    assert mrf["correlations"]["diff_pair_count_strictly_adjacent"] == 6
    assert mrf["correlations"]["r_mrf_net_vs_wastepaper_wpu0912"] is not None
    assert mrf["correlations"]["p_mrf_net_vs_wastepaper_wpu0912"] < 0.001
    assert mrf["correlations"]["r_diff_mrf_net_vs_wastepaper_wpu0912"] is not None

    pig_scheds = comp["pigouvian_and_bale_ratios"]["polymer_pigouvian_by_schedule"]
    assert set(pig_scheds.keys()) == {"california_2027", "colorado_2027", "oregon_2027", "oregon_2027_base"}
    assert len(pig_scheds["oregon_2027"]) == 8
    or_pla_rigid = next(r for r in pig_scheds["oregon_2027"] if r["polymer"] == "Compostable PLA (Rigid)")
    or_pla_film = next(r for r in pig_scheds["oregon_2027"] if r["polymer"] == "Compostable PLA (Film)")
    assert or_pla_rigid["rate_usd_per_lb"] == 0.44
    assert or_pla_film["rate_usd_per_lb"] == 0.56
    or_ldpe = next(r for r in pig_scheds["oregon_2027"] if "LDPE" in r["polymer"])
    assert or_ldpe["rate_usd_per_lb"] == 0.12
    assert or_ldpe["epr_to_bale_value_ratio"] < 4.0

    lev = comp["pigouvian_and_bale_ratios"]["stream_carbon_leverage"]
    assert len(lev) == 7
    assert sum(s["landfilled_2018_kt"] for s in lev) == 30470.0
    assert comp["policy_incentives"]["deposit_vs_non_deposit"]["ten_cent_ex_ct_avg_2025_pct"] == 78.5
    assert "connecticut_before_after_2023_to_2025" in comp["policy_incentives"]["deposit_vs_non_deposit"]

    # v2.1 checks: EPA SMM consistent MSW boundary, 10-K MD&A volume robustness, ROTIC, norm NERC, FSW sensitivity
    fate = json.loads((REAL_DIR / "epa_packaging_fate.json").read_text(encoding="utf-8"))
    assert fate["packaging_share_of_epa_landfilled_plastics_2018_pct"] == 37.4
    assert fate["us_all_msw_plastics_2018_landfilled_kt"] == 26970

    for t in ("KO", "PEP", "CL", "MDLZ", "KDP", "MKC", "TGT"):
        assert by_t[t]["mda_sign_agrees_with_sector_cpi"] is True
    for t in ("SBUX", "WMT"):
        assert by_t[t]["mda_org_vol_intensity_chg_pct"] is None

    by_layer = {m["layer"]: m for m in ext["value_chain_margins"]}
    big3 = by_layer["National Waste & Landfill Giants (WM, RSG, WCN)"]
    conv = by_layer["Packaging Converters"]
    assert all(
        m["median_rotic_pct"] is not None
        and m["median_gw_intangibles_pct_assets"] is not None
        and m["median_ebit_net_ppe_pct"] is not None
        for m in ext["value_chain_margins"]
    )
    assert 20.0 <= big3["median_rotic_pct"] <= 28.0
    assert 11.0 <= conv["median_rotic_pct"] <= 16.0
    assert big3["median_rotic_pct"] > conv["median_rotic_pct"]

    assert mrf["correlations"]["r_diff_norm_mrf_net_vs_wastepaper_wpu0912"] > 0.78
    assert mrf["correlations"]["p_diff_norm_mrf_net_vs_wastepaper_wpu0912"] < 0.01

    pp_inc = PACKAGING_ARCHETYPES["virgin_pp_container"]
    fiber_alt = PACKAGING_ARCHETYPES["pcr_paperboard_container"]
    for jkey, fsw_rate in (("colorado_2027", 0.35), ("oregon_2027", 0.43)):
        sched = PUBLIC_EPR_SCHEDULES[jkey]
        fsw_sched = replace(sched, base_rates_per_lb={**sched.base_rates_per_lb, "Paper Packaging": fsw_rate})
        res = compare_packaging_swap(pp_inc, fiber_alt, 600.0, 3.25, 1_000_000, jkey, True, 0.0, schedule_override=fsw_sched)
        assert res["breakeven"]["breakeven_miles"] > 2500.0


