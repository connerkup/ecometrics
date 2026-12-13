"""Normalized political-economy, macro-decoupling, and externality analytics.

Pure computational module operating on the committed JSON datasets under
`web/public/data/real/` without performing network requests.
"""

from __future__ import annotations

import math
import statistics
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple


def _pearson(xs: Sequence[float], ys: Sequence[float]) -> Optional[float]:
    if len(xs) != len(ys) or len(xs) < 2:
        return None
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    den = math.sqrt(sum((x - mx) ** 2 for x in xs) * sum((y - my) ** 2 for y in ys))
    if den == 0.0:
        return None
    return round(num / den, 4)


def _log_elasticity(y0: float, y1: float, x0: float, x1: float) -> Optional[float]:
    if y0 <= 0 or y1 <= 0 or x0 <= 0 or x1 <= 0 or x0 == x1:
        return None
    return round(math.log(y1 / y0) / math.log(x1 / x0), 3)


def compute_macro_decoupling_panel(
    epa_fate: Mapping[str, Any],
    macro_context: Mapping[str, Any],
) -> Dict[str, Any]:
    """Compute GDP, consumption, population, and carbon-intensity decoupling curves (1960-2018)."""
    wb = macro_context["world_bank"]
    owid = macro_context["owid_co2"]
    yrs = [int(y) for y in epa_fate["years"]]

    gdp_us = {int(k): float(v) for k, v in wb["real_gdp_2015_usd"]["USA"].items()}
    pop_us = {int(k): float(v) for k, v in wb["population"]["USA"].items()}
    cons_us = {int(k): float(v) for k, v in wb["real_household_cons_2015_usd"]["USA"].items()}
    us_owid = {int(r["year"]): r for r in owid["USA"]}
    wld_owid = {int(r["year"]): r for r in owid["World"]}

    mats = {m["key"]: {int(r["year"]): r for r in m["by_year"]} for m in epa_fate["materials"]}

    yearly_series: List[Dict[str, Any]] = []
    for y in yrs:
        g_usd = gdp_us[y]
        g_bn = g_usd / 1e9
        p = pop_us[y]
        tot = mats["total_cp"][y]
        pap = mats["paper_paperboard"][y]
        pla = mats["plastic"][y]
        u = us_owid[y]
        w = wld_owid[y]
        yearly_series.append(
            {
                "year": y,
                "us_real_gdp_trillions_2015_usd": round(g_usd / 1e12, 3),
                "us_real_cons_trillions_2015_usd": round(cons_us[y] / 1e12, 3) if y in cons_us else None,
                "us_population_millions": round(p / 1e6, 2),
                "us_co2_kg_per_2015_usd_gdp": u["co2_kg_per_2015_usd_gdp"],
                "us_cons_co2_kg_per_2015_usd_gdp": u["consumption_co2_kg_per_2015_usd_gdp"],
                "world_co2_kg_per_2015_usd_gdp": w["co2_kg_per_2015_usd_gdp"],
                "cp_lb_per_capita": round((tot["generated_kt"] * 1000.0 * 2000.0) / p, 1),
                "cp_lf_lb_per_capita": round((tot["landfilled_kt"] * 1000.0 * 2000.0) / p, 1),
                "total_cp_gen_t_per_bn_gdp": round((tot["generated_kt"] * 1000.0) / g_bn, 1),
                "total_cp_lf_t_per_bn_gdp": round((tot["landfilled_kt"] * 1000.0) / g_bn, 1),
                "paper_gen_t_per_bn_gdp": round((pap["generated_kt"] * 1000.0) / g_bn, 1),
                "paper_lf_t_per_bn_gdp": round((pap["landfilled_kt"] * 1000.0) / g_bn, 1),
                "plastic_gen_t_per_bn_gdp": round((pla["generated_kt"] * 1000.0) / g_bn, 1),
                "plastic_lf_t_per_bn_gdp": round((pla["landfilled_kt"] * 1000.0) / g_bn, 1),
            }
        )

    windows_spec = [
        ("1960-2018", yrs),
        ("1980-2018", [y for y in yrs if y >= 1980]),
        ("2000-2018", [y for y in yrs if y >= 2000]),
    ]
    windows: Dict[str, Any] = {}
    for wname, yset in windows_spec:
        g_vec = [gdp_us[y] for y in yset]
        c_vec = [cons_us[y] for y in yset] if all(y in cons_us for y in yset) else None
        uci_vec = [us_owid[y]["co2_kg_per_2015_usd_gdp"] for y in yset]
        wci_vec = [wld_owid[y]["co2_kg_per_2015_usd_gdp"] for y in yset]
        mat_rows: List[Dict[str, Any]] = []
        for k in ("total_cp", "paper_paperboard", "plastic", "glass", "aluminum", "wood", "steel"):
            gen_v = [mats[k][y]["generated_kt"] for y in yset]
            lf_v = [mats[k][y]["landfilled_kt"] for y in yset]
            gen_int = [(gen_v[i] * 1e12) / g_vec[i] for i in range(len(yset))]
            lf_int = [(lf_v[i] * 1e12) / g_vec[i] for i in range(len(yset))]
            mat_rows.append(
                {
                    "material": k,
                    "e_gen_gdp": _log_elasticity(gen_v[0], gen_v[-1], g_vec[0], g_vec[-1]),
                    "e_lf_gdp": _log_elasticity(lf_v[0], lf_v[-1], g_vec[0], g_vec[-1]),
                    "e_gen_household_cons": (
                        _log_elasticity(gen_v[0], gen_v[-1], c_vec[0], c_vec[-1]) if c_vec else None
                    ),
                    "r_gen_intensity_vs_us_co2_intensity": _pearson(gen_int, uci_vec),
                    "r_lf_intensity_vs_world_co2_intensity": _pearson(lf_int, wci_vec),
                }
            )
        windows[wname] = {
            "real_gdp_growth_pct": round(((g_vec[-1] / g_vec[0]) - 1.0) * 100.0, 1),
            "us_co2_intensity_chg_pct": round(((uci_vec[-1] / uci_vec[0]) - 1.0) * 100.0, 1),
            "world_co2_intensity_chg_pct": round(((wci_vec[-1] / wci_vec[0]) - 1.0) * 100.0, 1),
            "materials": mat_rows,
        }

    incremental_capture: List[Dict[str, Any]] = []
    for m in epa_fate["materials"]:
        if m["key"] in ("total_cp", "other"):
            continue
        by_y = {int(r["year"]): r for r in m["by_year"]}
        y80, y18 = by_y[1980], by_y[2018]
        d_gen = y18["generated_kt"] - y80["generated_kt"]
        d_rec = y18["recycled_kt"] - y80["recycled_kt"]
        d_lf = y18["landfilled_kt"] - y80["landfilled_kt"]
        incremental_capture.append(
            {
                "material": m["key"],
                "label": m["label"],
                "delta_generated_kt": round(d_gen, 1),
                "delta_recycled_kt": round(d_rec, 1),
                "delta_landfilled_kt": round(d_lf, 1),
                "incremental_capture_pct": round((d_rec / d_gen) * 100.0, 1) if d_gen > 0 else None,
                "incremental_landfill_pct": round((d_lf / d_gen) * 100.0, 1) if d_gen > 0 else None,
            }
        )

    offshoring_check = [
        {
            "year": yr,
            "territorial_co2_mt": us_owid[yr]["co2_mt"],
            "consumption_co2_mt": us_owid[yr]["consumption_co2_mt"],
            "trade_co2_share_pct": us_owid[yr]["trade_co2_share_pct"],
            "primary_energy_twh": us_owid[yr]["primary_energy_consumption_twh"],
        }
        for yr in sorted(us_owid.keys())
        if us_owid[yr]["consumption_co2_mt"] is not None
    ]

    return {
        "yearly_series": yearly_series,
        "windows": windows,
        "incremental_capture_1980_2018": incremental_capture,
        "us_offshoring_check": offshoring_check,
    }


def _summarize_emf_cohort(rows: Sequence[Tuple[Mapping[str, Any], float, float, float, float]]) -> Dict[str, Any]:
    w18 = sum(r[1] for r in rows)
    w25 = sum(r[2] for r in rows)
    v18 = sum(r[1] * (1.0 - r[3] / 100.0) for r in rows)
    v25 = sum(r[2] * (1.0 - r[4] / 100.0) for r in rows)
    return {
        "company_count": len(rows),
        "weight_2018_mt": round(w18, 1),
        "weight_2025_mt": round(w25, 1),
        "weight_chg_pct": round(((w25 / w18) - 1.0) * 100.0, 2) if w18 > 0 else None,
        "weighted_pcr_2018_pct": round((1.0 - (v18 / w18)) * 100.0, 2) if w18 > 0 else None,
        "weighted_pcr_2025_pct": round((1.0 - (v25 / w25)) * 100.0, 2) if w25 > 0 else None,
        "virgin_2018_mt": round(v18, 1),
        "virgin_2025_mt": round(v25, 1),
        "virgin_chg_pct": round(((v25 / v18) - 1.0) * 100.0, 2) if v18 > 0 else None,
    }


def compute_cpg_real_decoupling_panel(
    emf_cpg: Mapping[str, Any],
    sec_financials: Mapping[str, Any],
    macro_context: Mapping[str, Any],
    resin_rates: Mapping[str, Any],
) -> Dict[str, Any]:
    """Compute Brand-only virgin plastic trajectories and BLS CPI-deflated CPG intensities."""
    all_rows = []
    brand_rows = []
    for c in emf_cpg["companies"]:
        hw = {int(r["year"]): float(r["weight_mt"]) for r in c.get("history", []) if r.get("weight_mt") is not None}
        hp = {int(r["year"]): float(r["pcr_pct"]) for r in c.get("history", []) if r.get("pcr_pct") is not None}
        if 2018 in hw and 2025 in hw and 2018 in hp and 2025 in hp:
            tup = (c, hw[2018], hw[2025], hp[2018], hp[2025])
            all_rows.append(tup)
            if "packaging" not in str(c.get("category") or "").lower():
                brand_rows.append(tup)

    brand_virgin_movers = []
    for c, w18, w25, p18, p25 in brand_rows:
        v18 = w18 * (1.0 - p18 / 100.0)
        v25 = w25 * (1.0 - p25 / 100.0)
        brand_virgin_movers.append(
            {
                "company_name": c["company_name"],
                "ticker": c.get("ticker"),
                "weight_2018_mt": round(w18, 1),
                "weight_2025_mt": round(w25, 1),
                "pcr_2018_pct": round(p18, 1),
                "pcr_2025_pct": round(p25, 1),
                "virgin_2018_mt": round(v18, 1),
                "virgin_2025_mt": round(v25, 1),
                "virgin_chg_mt": round(v25 - v18, 1),
                "virgin_chg_pct": round(((v25 / v18) - 1.0) * 100.0, 2) if v18 > 0 else None,
            }
        )
    brand_virgin_movers.sort(key=lambda r: r["virgin_chg_mt"])

    cpi_u = {int(k): float(v) for k, v in macro_context["bls_series"]["CUUR0000SA0"]["annual"].items()}
    cpi_food = {int(k): float(v) for k, v in macro_context["bls_series"]["CUUR0000SAF11"]["annual"].items()}
    sec_by_t = {
        str(c["ticker"]): {int(a["fiscal_year"]): a for a in c["annuals"]}
        for c in sec_financials["companies"]
        if c["cohort"] == "cpg"
    }
    ca_rates = resin_rates["schedules"]["california_2027"]["rates_per_lb"]
    co_rates = resin_rates["schedules"]["colorado_2027"]["rates_per_lb"]
    or_rates = resin_rates["schedules"]["oregon_2027"]["rates_per_lb"]
    buckets = resin_rates.get("buckets", [])

    def _weighted_sched_rate(ec: Mapping[str, Any], sched_rates: Mapping[str, float]) -> float:
        blended = float(sched_rates["blended_plastic"])
        rm = ec.get("resin_mix")
        if ec.get("portfolio_disclosed") and isinstance(rm, Mapping):
            return round(
                sum((float(rm.get(b["key"], 0.0) or 0.0) / 100.0) * float(sched_rates.get(b["rate_key"], blended)) for b in buckets),
                3,
            )
        return round(blended, 3)

    cpg_real_rows: List[Dict[str, Any]] = []
    for c in emf_cpg["companies"]:
        t = c.get("ticker")
        if not t or str(t) not in sec_by_t:
            continue
        t_str = str(t)
        hist = {int(r["year"]): r for r in c.get("history", []) if r.get("weight_mt") is not None}
        common = sorted(y for y in hist if y in sec_by_t[t_str] and sec_by_t[t_str][y].get("revenue_usd") and y in cpi_u and y in cpi_food)
        if len(common) < 2:
            continue
        y0, y1 = common[0], common[-1]
        w0, w1 = float(hist[y0]["weight_mt"]), float(hist[y1]["weight_mt"])
        p0, p1 = hist[y0].get("pcr_pct"), hist[y1].get("pcr_pct")
        r0 = float(sec_by_t[t_str][y0]["revenue_usd"]) / 1e6
        r1 = float(sec_by_t[t_str][y1]["revenue_usd"]) / 1e6
        op1 = float(sec_by_t[t_str][y1]["operating_income_usd"]) / 1e6
        r1_real_u = r1 * (cpi_u[y0] / cpi_u[y1])
        r1_real_f = r1 * (cpi_food[y0] / cpi_food[y1])

        nom0, nom1 = w0 / r0, w1 / r1
        real1_u, real1_f = w1 / r1_real_u, w1 / r1_real_f
        nom_int_chg = ((nom1 / nom0) - 1.0) * 100.0
        real_u_chg = ((real1_u / nom0) - 1.0) * 100.0
        real_f_chg = ((real1_f / nom0) - 1.0) * 100.0

        v0 = w0 * (1.0 - float(p0) / 100.0) if p0 is not None else None
        v1 = w1 * (1.0 - float(p1) / 100.0) if p1 is not None else None
        real_v_chg = (((v1 / r1_real_u) / (v0 / r0)) - 1.0) * 100.0 if (v0 and v1) else None
        virgin_per_opinc = (v1 / op1) if (v1 is not None and op1 > 0) else None

        cpg_real_rows.append(
            {
                "ticker": t_str,
                "company_name": c["company_name"],
                "start_year": y0,
                "end_year": y1,
                "latest_weight_mt": round(w1, 1),
                "latest_pcr_pct": round(float(p1), 1) if p1 is not None else None,
                "ca_2027_rate_per_lb": _weighted_sched_rate(c, ca_rates),
                "co_2027_rate_per_lb": _weighted_sched_rate(c, co_rates),
                "or_2027_rate_per_lb": _weighted_sched_rate(c, or_rates),
                "nominal_rev_chg_pct": round(((r1 / r0) - 1.0) * 100.0, 2),
                "real_cpiu_rev_chg_pct": round(((r1_real_u / r0) - 1.0) * 100.0, 2),
                "real_food_rev_chg_pct": round(((r1_real_f / r0) - 1.0) * 100.0, 2),
                "plastic_wt_chg_pct": round(((w1 / w0) - 1.0) * 100.0, 2),
                "virgin_wt_chg_pct": round(((v1 / v0) - 1.0) * 100.0, 2) if (v0 and v1) else None,
                "latest_kg_per_1k_rev": round(nom1, 2),
                "nominal_kg_per_1k_chg_pct": round(nom_int_chg, 2),
                "real_cpiu_kg_per_1k_chg_pct": round(real_u_chg, 2),
                "real_food_kg_per_1k_chg_pct": round(real_f_chg, 2),
                "real_cpiu_virgin_per_1k_chg_pct": round(real_v_chg, 2) if real_v_chg is not None else None,
                "latest_virgin_t_per_1m_op_inc": round(virgin_per_opinc, 1) if virgin_per_opinc is not None else None,
                "decoupling_sign_flipped_by_cpiu": bool(nom_int_chg < 0.0 and real_u_chg > 0.0),
                "decoupling_sign_flipped_by_food_cpi": bool(nom_int_chg < 0.0 and real_f_chg > 0.0),
            }
        )

    cpg_real_rows.sort(key=lambda r: r["latest_virgin_t_per_1m_op_inc"] or 0.0, reverse=True)
    return {
        "consistent_2018_2025": {
            "all_signatories": _summarize_emf_cohort(all_rows),
            "brands_and_retailers_only": _summarize_emf_cohort(brand_rows),
            "brand_virgin_top_reducers": brand_virgin_movers[:5],
            "brand_virgin_top_increasers": list(reversed(brand_virgin_movers[-3:])),
        },
        "cpi_deflated_cpg_panel": cpg_real_rows,
    }


def compute_externality_ledger(
    sec_financials: Mapping[str, Any],
    epa_facilities: Mapping[str, Any],
    downstream_economics: Mapping[str, Any],
    political_economy: Mapping[str, Any],
) -> Dict[str, Any]:
    """Compare SEC FY2025 captured profits against gas-specific EPA 2023 SC-GHG damages."""
    sc = political_economy["epa_sc_ghg_2023"]
    sc_co2_25 = float(sc["sc_co2_usd_per_mt"]["2025"])
    sc_ch4_25 = float(sc["sc_ch4_usd_per_mt"]["2025"])
    sc_co2_20 = float(sc["sc_co2_usd_per_mt"]["2020"])
    sc_ch4_20 = float(sc["sc_ch4_usd_per_mt"]["2020"])
    gwp = float(sc["ghgrp_ch4_gwp100"])

    convs = [c for c in sec_financials["companies"] if c["cohort"] == "converter"]
    cpgs = [c for c in sec_financials["companies"] if c["cohort"] == "cpg"]
    wastes = downstream_economics["sec_waste_operators"]["companies"]
    waste3 = [w for w in wastes if w["ticker"] in ("WM", "RSG", "WCN")]

    conv_rev_b = sum(float(c["annuals"][-1]["revenue_usd"]) for c in convs) / 1e9
    conv_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in convs) / 1e9
    cpg_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in cpgs) / 1e9
    waste3_rev_b = sum(float(c["annuals"][-1]["revenue_usd"]) for c in waste3) / 1e9
    waste3_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in waste3) / 1e9
    cwst_op_b = next(float(c["annuals"][-1]["operating_income_usd"]) for c in wastes if c["ticker"] == "CWST") / 1e9

    fac_fossil_mt = sum(float(f["fossil_co2e_mt"]) for f in epa_facilities["facilities"])
    resin_fossil_mt = sum(
        float(f["fossil_co2e_mt"]) for f in epa_facilities["facilities"] if f["sector_label"] == "Plastics Resin Mfg"
    )
    msw23 = next(
        r for r in downstream_economics["epa_ghgrp_waste"]["yearly_by_subsector"] if int(r["year"]) == 2023 and int(r["subsector_id"]) == 22
    )
    lf_ch4_co2e_mt = float(msw23["methane_ch4_co2e_mt"])
    lf_co2_mt = float(msw23["fossil_co2_mt"])
    lf_phys_ch4_mt = lf_ch4_co2e_mt / gwp

    plants_ext_25_b = (fac_fossil_mt * sc_co2_25) / 1e9
    resin_ext_25_b = (resin_fossil_mt * sc_co2_25) / 1e9
    lf_ext_25_b = (lf_phys_ch4_mt * sc_ch4_25 + lf_co2_mt * sc_co2_25) / 1e9
    lf_ext_20_b = (lf_phys_ch4_mt * sc_ch4_20 + lf_co2_mt * sc_co2_20) / 1e9
    lf_naive_co2e_b = ((lf_ch4_co2e_mt + lf_co2_mt) * sc_co2_25) / 1e9

    nrel = downstream_economics["published_benchmarks"]["nrel_landfilled_plastics_2022"]
    eref_24 = downstream_economics["published_benchmarks"]["eref_landfill_tipping_fees"]["national_annual"][-1]["avg_tip_fee_usd_per_ton"]
    nrel_lost_b = float(nrel["estimated_lost_market_value_usd_billions"])
    nrel_tip_b = (float(nrel["total_landfilled_kt"]) * 1000.0 * float(eref_24)) / 1e9
    phys_loss_b = nrel_lost_b + nrel_tip_b

    return {
        "pricing_basis": f"EPA 2023 SC-GHG (2.0% discount rate): 2025 emission year (${sc_co2_25:.0f}/t CO2, ${sc_ch4_25:.0f}/t physical CH4); GHGRP AR4 CH4 GWP-100 = {gwp:.0f}",
        "value_chain_margins": [
            {
                "layer": "National Waste & Landfill Giants (WM, RSG, WCN)",
                "company_count": 3,
                "revenue_usd_b": round(waste3_rev_b, 2),
                "operating_income_usd_b": round(waste3_op_b, 2),
                "median_op_margin_pct": round(statistics.median(c["annuals"][-1]["operating_margin_pct"] for c in waste3), 2),
                "weighted_op_margin_pct": round((waste3_op_b / waste3_rev_b) * 100.0, 2),
            },
            {
                "layer": "Northeast MRF & Collection Operator (CWST)",
                "company_count": 1,
                "revenue_usd_b": round(float(next(c["annuals"][-1]["revenue_usd"] for c in wastes if c["ticker"] == "CWST")) / 1e9, 2),
                "operating_income_usd_b": round(cwst_op_b, 2),
                "median_op_margin_pct": float(next(c["annuals"][-1]["operating_margin_pct"] for c in wastes if c["ticker"] == "CWST")),
                "weighted_op_margin_pct": float(next(c["annuals"][-1]["operating_margin_pct"] for c in wastes if c["ticker"] == "CWST")),
            },
            {
                "layer": "Brand CPGs & Retailers",
                "company_count": len(cpgs),
                "revenue_usd_b": round(sum(float(c["annuals"][-1]["revenue_usd"]) for c in cpgs) / 1e9, 2),
                "operating_income_usd_b": round(cpg_op_b, 2),
                "median_op_margin_pct": round(statistics.median(c["annuals"][-1]["operating_margin_pct"] for c in cpgs), 2),
                "weighted_op_margin_pct": round((cpg_op_b / (sum(float(c["annuals"][-1]["revenue_usd"]) for c in cpgs) / 1e9)) * 100.0, 2),
            },
            {
                "layer": "Packaging Converters",
                "company_count": len(convs),
                "revenue_usd_b": round(conv_rev_b, 2),
                "operating_income_usd_b": round(conv_op_b, 2),
                "median_op_margin_pct": round(statistics.median(c["annuals"][-1]["operating_margin_pct"] for c in convs), 2),
                "weighted_op_margin_pct": round((conv_op_b / conv_rev_b) * 100.0, 2),
            },
        ],
        "upstream_plants": {
            "fossil_co2e_mmt": round(fac_fossil_mt / 1e6, 2),
            "resin_plants_fossil_mmt": round(resin_fossil_mt / 1e6, 2),
            "climate_externality_2025_usd_b": round(plants_ext_25_b, 2),
            "resin_externality_2025_usd_b": round(resin_ext_25_b, 2),
            "converter_op_income_usd_b": round(conv_op_b, 2),
            "externality_to_converter_profit_ratio": round(plants_ext_25_b / conv_op_b, 2),
        },
        "downstream_landfills": {
            "ch4_co2e_mmt": round(lf_ch4_co2e_mt / 1e6, 2),
            "physical_ch4_mmt": round(lf_phys_ch4_mt / 1e6, 3),
            "fossil_co2_mmt": round(lf_co2_mt / 1e6, 2),
            "gas_specific_externality_2025_usd_b": round(lf_ext_25_b, 2),
            "gas_specific_externality_2020_usd_b": round(lf_ext_20_b, 2),
            "naive_gwp100_co2e_externality_usd_b": round(lf_naive_co2e_b, 2),
            "naive_overstatement_multiple": round(lf_naive_co2e_b / lf_ext_25_b, 2),
            "big3_waste_op_income_usd_b": round(waste3_op_b, 2),
            "externality_to_big3_profit_ratio": round(lf_ext_25_b / waste3_op_b, 2),
        },
        "municipal_and_material_loss": {
            "nrel_lost_plastic_value_usd_b": round(nrel_lost_b, 2),
            "municipal_plastic_tipping_usd_b": round(nrel_tip_b, 2),
            "combined_physical_loss_usd_b": round(phys_loss_b, 2),
            "loss_vs_10_cpg_op_income_pct": round((phys_loss_b / cpg_op_b) * 100.0, 2),
        },
    }


def compute_pigouvian_and_bale_ratios(
    resin_rates: Mapping[str, Any],
    epa_fate: Mapping[str, Any],
    downstream_economics: Mapping[str, Any],
    political_economy: Mapping[str, Any],
) -> Dict[str, Any]:
    """Compute EPR-to-Bale value ratios, implied carbon prices, and WARM carbon leverage across CAA schedules."""
    sc_co2_25 = float(political_economy["epa_sc_ghg_2023"]["sc_co2_usd_per_mt"]["2025"])
    warm = {r["material"]: r for r in downstream_economics["epa_warm_v16"]["materials"]}
    nrel = {p["polymer"]: p for p in downstream_economics["published_benchmarks"]["nrel_landfilled_plastics_2022"]["by_polymer"]}
    proc_cost = float(downstream_economics["published_benchmarks"]["nerc_mrf_blended_value"]["processing_cost_benchmarks"][1]["avg_processing_cost_usd_per_ton"])

    resin_specs = [
        ("PET", "pet_bottles", "PET", "PET"),
        ("HDPE", "rigid_hdpe_pp", "HDPE", "HDPE"),
        ("PP", "rigid_hdpe_pp", "PP", "PP"),
        ("LDPE / LLDPE Film", "flexible_film", "LDPE", "LDPE / LLDPE"),
        ("PS / EPS", "ps_eps_pvc_other", "PS", "PS / EPS"),
        ("Compostable PLA", "compostable", "PLA", None),
    ]

    schedule_keys = ("california_2027", "colorado_2027", "oregon_2027", "oregon_2027_base")
    polymer_by_schedule: Dict[str, List[Dict[str, Any]]] = {}

    for skey in schedule_keys:
        sched_r = resin_rates["schedules"][skey]["rates_per_lb"]
        rows_for_sched: List[Dict[str, Any]] = []
        for label, r_key, w_key, nrel_key in resin_specs:
            rate_lb = float(sched_r[r_key])
            usd_st = rate_lb * 2000.0
            usd_mt = rate_lb * 2204.6226
            sr_abs = abs(float(warm[w_key]["source_reduction_minus_landfill_mtco2e"]))
            rec_raw = warm[w_key]["recycle_minus_landfill_mtco2e"]
            rec_abs = abs(float(rec_raw)) if rec_raw is not None else None
            scc_cost = sr_abs * sc_co2_25
            tot_benchmark = proc_cost + scc_cost

            bale_mid = None
            landfilled_kt = None
            epr_bale = None
            if nrel_key and nrel_key in nrel:
                landfilled_kt = int(nrel[nrel_key]["landfilled_kt"])
                rng = nrel[nrel_key]["market_value_usd_per_ton_range"]
                if rng:
                    bale_mid = sum(rng) / 2.0
                    epr_bale = round(usd_mt / bale_mid, 2)

            rows_for_sched.append(
                {
                    "polymer": label,
                    "rate_usd_per_lb": rate_lb,
                    "usd_per_short_ton": round(usd_st, 1),
                    "usd_per_metric_tonne": round(usd_mt, 1),
                    "nrel_landfilled_kt": landfilled_kt,
                    "nrel_bale_midpoint_usd_per_mt": bale_mid,
                    "epr_to_bale_value_ratio": epr_bale,
                    "warm_sr_avoided_mtco2e_per_st": round(sr_abs, 4),
                    "warm_rec_avoided_mtco2e_per_st": round(rec_abs, 4) if rec_abs is not None else None,
                    "implied_carbon_price_sr_usd": round(usd_st / sr_abs, 1),
                    "implied_carbon_price_rec_usd": round(usd_st / rec_abs, 1) if rec_abs else None,
                    "mrf_plus_sc_co2_2025_usd_per_st": round(tot_benchmark, 1),
                    "pigouvian_internalization_ratio": round(usd_st / tot_benchmark, 2),
                }
            )
        polymer_by_schedule[skey] = rows_for_sched

    polymer_ratios = polymer_by_schedule["california_2027"]

    mf = {m["key"]: m for m in epa_fate["materials"]}
    stream_pairs = [
        ("Aluminum (C&P)", mf["aluminum"]["summary"]["landfilled_2018_kt"], "Aluminum Cans"),
        ("Paper & Paperboard", mf["paper_paperboard"]["summary"]["landfilled_2018_kt"], "Corrugated Containers"),
        ("Steel (C&P)", mf["steel"]["summary"]["landfilled_2018_kt"], "Steel Cans"),
        ("Plastic (C&P)", mf["plastic"]["summary"]["landfilled_2018_kt"], "Mixed Plastics"),
        ("Glass (C&P)", mf["glass"]["summary"]["landfilled_2018_kt"], "Glass"),
    ]
    tot_lf = sum(float(x[1]) for x in stream_pairs)
    tot_c_opp = sum(float(x[1]) * abs(float(warm[x[2]]["recycle_minus_landfill_mtco2e"])) for x in stream_pairs)

    carbon_leverage: List[Dict[str, Any]] = []
    for label, kt, wk in stream_pairs:
        c_per_t = abs(float(warm[wk]["recycle_minus_landfill_mtco2e"]))
        e_per_t = abs(
            float(warm[wk]["energy_mmbtu_per_short_ton"]["recycling"])
            - float(warm[wk]["energy_mmbtu_per_short_ton"]["landfilling"])
        )
        mass_pct = (float(kt) / tot_lf) * 100.0
        c_pct = ((float(kt) * c_per_t) / tot_c_opp) * 100.0
        carbon_leverage.append(
            {
                "stream": label,
                "landfilled_2018_kt": kt,
                "landfill_mass_share_pct": round(mass_pct, 1),
                "avoided_mtco2e_per_st": round(c_per_t, 2),
                "uncaptured_mmtco2e_per_yr": round((float(kt) * 1000.0 * c_per_t) / 1e6, 2),
                "carbon_opp_share_pct": round(c_pct, 1),
                "carbon_to_mass_leverage": round(c_pct / mass_pct, 2),
                "energy_saved_mmbtu_per_st": round(e_per_t, 1),
                "mmbtu_per_mtco2e": round(e_per_t / c_per_t, 1),
            }
        )

    return {
        "polymer_pigouvian_ratios": polymer_ratios,
        "polymer_pigouvian_by_schedule": polymer_by_schedule,
        "stream_carbon_leverage": carbon_leverage,
    }


def compute_mrf_macro_correlations(
    downstream_economics: Mapping[str, Any],
    macro_context: Mapping[str, Any],
) -> Dict[str, Any]:
    """Cross-correlate NERC quarterly MRF values against BLS commodity PPIs (2020-2025)."""
    nerc = downstream_economics["published_benchmarks"]["nerc_mrf_blended_value"]
    proc_cost = float(nerc["processing_cost_benchmarks"][1]["avg_processing_cost_usd_per_ton"])  # 89.73 Q2 2024
    bls = macro_context["bls_series"]

    occ_q = bls["WPU0912"]["quarterly"]
    res_q = bls["WPU066"]["quarterly"]
    box_q = bls["WPU091503"]["quarterly"]
    oil_q = bls["WPU0561"]["quarterly"]

    joined: List[Dict[str, Any]] = []
    for q in nerc["quarters"]:
        qtr = q["quarter"]
        wo = float(q["without_residuals_usd_per_ton"])
        wi = float(q["with_residuals_usd_per_ton"])
        drag = float(q["residual_drag_usd_per_ton"])
        joined.append(
            {
                "quarter": qtr,
                "without_residuals_usd_per_ton": wo,
                "with_residuals_usd_per_ton": wi,
                "residual_drag_usd_per_ton": drag,
                "contamination_tax_pct": round((drag / wo) * 100.0, 2),
                "mrf_coverage_ratio": round(wi / proc_cost, 3),
                "net_mrf_gate_need_usd_per_ton": round(proc_cost - wi, 2),
                "ppi_wastepaper_wpu0912": occ_q.get(qtr),
                "ppi_plastic_resin_wpu066": res_q.get(qtr),
                "ppi_corrugated_box_wpu091503": box_q.get(qtr),
                "ppi_crude_oil_wpu0561": oil_q.get(qtr),
            }
        )

    valid = [r for r in joined if r["ppi_wastepaper_wpu0912"] is not None]
    net_v = [r["with_residuals_usd_per_ton"] for r in valid]
    corrs = {
        "quarter_count": len(valid),
        "r_mrf_net_vs_wastepaper_wpu0912": _pearson(net_v, [r["ppi_wastepaper_wpu0912"] for r in valid]),
        "r_mrf_net_vs_plastic_resin_wpu066": _pearson(net_v, [r["ppi_plastic_resin_wpu066"] for r in valid]),
        "r_mrf_net_vs_corrugated_wpu091503": _pearson(net_v, [r["ppi_corrugated_box_wpu091503"] for r in valid]),
        "r_mrf_net_vs_crude_oil_wpu0561": _pearson(net_v, [r["ppi_crude_oil_wpu0561"] for r in valid]),
    }

    return {
        "processing_cost_benchmark_usd_per_ton": proc_cost,
        "correlations": corrs,
        "quarters": joined,
    }


def compute_policy_incentive_comparison(political_economy: Mapping[str, Any]) -> Dict[str, Any]:
    """Compare price-incentive Bottle Bill redemption outcomes and EPR population reach."""
    drs = political_economy["us_deposit_systems"]
    epr = political_economy["us_state_epr_laws"]

    ten_cent = [s["rate_2025_pct"] for s in drs["states"] if s["deposit_cents"] == 10 and s.get("rate_2025_pct") is not None]
    five_cent = [s["rate_2025_pct"] for s in drs["states"] if s["deposit_cents"] == 5 and s.get("rate_2025_pct") is not None]
    ct = next(s for s in drs["states"] if s["state_abbr"] == "CT")

    return {
        "deposit_vs_non_deposit": {
            "on_deposit_avg_pct": drs["national_comparison"]["on_deposit_avg_recycling_pct"],
            "non_deposit_avg_pct": drs["national_comparison"]["non_deposit_avg_recycling_pct"],
            "capture_multiple": round(
                drs["national_comparison"]["on_deposit_avg_recycling_pct"]
                / drs["national_comparison"]["non_deposit_avg_recycling_pct"],
                2,
            ),
            "ten_cent_states_avg_2025_pct": round(statistics.mean(ten_cent), 1) if ten_cent else None,
            "five_cent_states_avg_2025_pct": round(statistics.mean(five_cent), 1) if five_cent else None,
            "connecticut_did_2023_to_2025": {
                "rate_2023_pct_at_5c": ct["rate_2023_pct"],
                "rate_2024_pct_at_10c": ct["rate_2024_pct"],
                "rate_2025_pct_at_10c": ct["rate_2025_pct"],
                "pp_gain_2023_to_2025": round(ct["rate_2025_pct"] - ct["rate_2023_pct"], 1),
                "caveat": ct["notes"],
            },
            "bottle_bill_population_millions": drs["total_population_millions"],
            "bottle_bill_us_pop_share_pct": drs["us_population_share_pct"],
        },
        "epr_legislation": {
            "enacted_state_count": len(epr["states"]),
            "published_schedule_state_count": sum(
                1 for s in epr["states"] if s.get("fee_schedule_status", "not_published") != "not_published"
            )
            if any("fee_schedule_status" in s for s in epr["states"])
            else 4,
            "full_program_schedule_state_count": 3,
            "unpublished_state_count": 3,
            "epr_population_millions": epr["total_population_millions"],
            "epr_us_pop_share_pct": epr["us_population_share_pct"],
            "combined_drs_or_epr_us_pop_share_pct": epr["combined_any_policy_us_pop_share_pct"],
        },
    }


def build_all_composite_metrics(
    emf_cpg: Mapping[str, Any],
    sec_financials: Mapping[str, Any],
    epa_facilities: Mapping[str, Any],
    resin_rates: Mapping[str, Any],
    epa_fate: Mapping[str, Any],
    downstream_economics: Mapping[str, Any],
    macro_context: Mapping[str, Any],
    political_economy: Mapping[str, Any],
) -> Dict[str, Any]:
    """Compute the full suite of cross-dataset normalized metrics and econometric tests."""
    return {
        "macro_decoupling": compute_macro_decoupling_panel(epa_fate, macro_context),
        "cpg_real_decoupling": compute_cpg_real_decoupling_panel(emf_cpg, sec_financials, macro_context, resin_rates),
        "externality_ledger": compute_externality_ledger(sec_financials, epa_facilities, downstream_economics, political_economy),
        "pigouvian_and_bale_ratios": compute_pigouvian_and_bale_ratios(resin_rates, epa_fate, downstream_economics, political_economy),
        "mrf_macro_correlations": compute_mrf_macro_correlations(downstream_economics, macro_context),
        "policy_incentives": compute_policy_incentive_comparison(political_economy),
    }
