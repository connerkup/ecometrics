"""Normalized political-economy, macro-decoupling, and externality analytics.

Pure computational module operating on the committed JSON datasets under
`web/public/data/real/` without performing network requests.
"""

from __future__ import annotations

import math
import statistics
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from scipy import stats

MT_TO_SHORT_TON = 1.1023113109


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


def _pearson_with_p(xs: Sequence[float], ys: Sequence[float]) -> Tuple[Optional[float], Optional[float]]:
    if len(xs) != len(ys) or len(xs) < 3:
        return (_pearson(xs, ys), None)
    if len(set(xs)) < 2 or len(set(ys)) < 2:
        return (None, None)
    r, p = stats.pearsonr(xs, ys)
    if math.isnan(r) or math.isnan(p):
        return (None, None)
    return (round(float(r), 4), round(float(p), 4))


def _log_elasticity(y0: float, y1: float, x0: float, x1: float) -> Optional[float]:
    if y0 <= 0 or y1 <= 0 or x0 <= 0 or x1 <= 0 or x0 == x1:
        return None
    return round(math.log(y1 / y0) / math.log(x1 / x0), 3)


def _ols_log_elasticity(
    ys: Sequence[float],
    xs: Sequence[float],
) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    pairs = [(x, y) for x, y in zip(xs, ys) if x > 0 and y > 0]
    if len(pairs) < 3:
        return (None, None, None, None)
    lx = [math.log(p[0]) for p in pairs]
    ly = [math.log(p[1]) for p in pairs]
    reg = stats.linregress(lx, ly)
    return (
        round(float(reg.slope), 3),
        round(float(reg.stderr), 3),
        round(float(reg.rvalue ** 2), 3),
        round(float(reg.pvalue), 4),
    )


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
            g_ols, g_se, g_r2, _ = _ols_log_elasticity(gen_v, g_vec)
            l_ols, l_se, l_r2, l_p = _ols_log_elasticity(lf_v, g_vec)
            mat_rows.append(
                {
                    "material": k,
                    "e_gen_gdp": _log_elasticity(gen_v[0], gen_v[-1], g_vec[0], g_vec[-1]),
                    "e_lf_gdp": _log_elasticity(lf_v[0], lf_v[-1], g_vec[0], g_vec[-1]),
                    "e_gen_household_cons": (
                        _log_elasticity(gen_v[0], gen_v[-1], c_vec[0], c_vec[-1]) if c_vec else None
                    ),
                    "e_gen_gdp_ols": g_ols,
                    "e_gen_gdp_ols_se": g_se,
                    "e_gen_gdp_ols_r2": g_r2,
                    "e_lf_gdp_ols": l_ols,
                    "e_lf_gdp_ols_se": l_se,
                    "e_lf_gdp_ols_r2": l_r2,
                    "e_lf_gdp_ols_p": l_p,
                }
            )
        windows[wname] = {
            "obs_count": len(yset),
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

    series_by_y = {r["year"]: r for r in yearly_series}
    peak_pc_row = max(yearly_series, key=lambda r: float(r["cp_lb_per_capita"]))
    summary = {
        "real_gdp_growth_1960_2018_pct": round(((gdp_us[2018] / gdp_us[1960]) - 1.0) * 100.0, 1),
        "paper_pulled_from_landfills_1980_2018_mmt": round(
            (mats["paper_paperboard"][1980]["landfilled_kt"] - mats["paper_paperboard"][2018]["landfilled_kt"]) / 1000.0,
            1,
        ),
        "paper_lf_per_gdp_1980_2018_chg_pct": round(
            ((series_by_y[2018]["paper_lf_t_per_bn_gdp"] / series_by_y[1980]["paper_lf_t_per_bn_gdp"]) - 1.0) * 100.0,
            1,
        ),
        "plastic_lf_per_gdp_1980_2018_chg_pct": round(
            ((series_by_y[2018]["plastic_lf_t_per_bn_gdp"] / series_by_y[1980]["plastic_lf_t_per_bn_gdp"]) - 1.0) * 100.0,
            1,
        ),
        "cp_peak_lb_per_capita": round(float(peak_pc_row["cp_lb_per_capita"]), 1),
        "cp_peak_year": int(peak_pc_row["year"]),
    }

    return {
        "yearly_series": yearly_series,
        "summary": summary,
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


def _compound_pcts(pcts: Sequence[float]) -> float:
    acc = 1.0
    for p in pcts:
        acc *= 1.0 + float(p) / 100.0
    return (acc - 1.0) * 100.0


def compute_cpg_real_decoupling_panel(
    emf_cpg: Mapping[str, Any],
    sec_financials: Mapping[str, Any],
    macro_context: Mapping[str, Any],
    resin_rates: Mapping[str, Any],
    political_economy: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compute Brand-only virgin plastic trajectories and BLS CPI-deflated CPG intensities."""
    mda_cos: Mapping[str, Any] = (
        (political_economy or {}).get("sec_10k_mda_volume_pricing", {}).get("companies", {})
    )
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

    bls_series = macro_context["bls_series"]
    cpi_u = {int(k): float(v) for k, v in bls_series["CUUR0000SA0"]["annual"].items()}
    cpi_food = {int(k): float(v) for k, v in bls_series["CUUR0000SAF11"]["annual"].items()}
    sector_cpi_map: Dict[str, Tuple[str, str]] = {
        "KO": ("CUUR0000SAF11", "Food at Home"),
        "PEP": ("CUUR0000SAF11", "Food at Home"),
        "MDLZ": ("CUUR0000SAF11", "Food at Home"),
        "KDP": ("CUUR0000SAF11", "Food at Home"),
        "MKC": ("CUUR0000SAF11", "Food at Home"),
        "SBUX": ("CUUR0000SEFV", "Food Away From Home"),
        "CL": ("CUUR0000SEGB", "Personal Care"),
        "TGT": ("CUUR0000SACL1E", "Core Goods"),
        "WMT": ("CUUR0000SA0", "CPI-U All Items"),
    }
    cpi_series_by_id: Dict[str, Dict[int, float]] = {
        sid: {int(k): float(v) for k, v in bls_series[sid]["annual"].items()}
        for sid in ("CUUR0000SA0", "CUUR0000SAF11", "CUUR0000SEFV", "CUUR0000SACL1E", "CUUR0000SEGB")
        if sid in bls_series
    }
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
        sect_sid, sect_lbl = sector_cpi_map.get(t_str, ("CUUR0000SA0", "CPI-U All Items"))
        cpi_sect = cpi_series_by_id.get(sect_sid, cpi_u)
        hist = {int(r["year"]): r for r in c.get("history", []) if r.get("weight_mt") is not None}
        common = sorted(
            y
            for y in hist
            if y in sec_by_t[t_str]
            and sec_by_t[t_str][y].get("revenue_usd")
            and y in cpi_u
            and y in cpi_food
            and y in cpi_sect
        )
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
        r1_real_s = r1 * (cpi_sect[y0] / cpi_sect[y1])

        nom0, nom1 = w0 / r0, w1 / r1
        real1_u, real1_f, real1_s = w1 / r1_real_u, w1 / r1_real_f, w1 / r1_real_s
        nom_int_chg = ((nom1 / nom0) - 1.0) * 100.0
        real_u_chg = ((real1_u / nom0) - 1.0) * 100.0
        real_f_chg = ((real1_f / nom0) - 1.0) * 100.0
        real_s_chg = ((real1_s / nom0) - 1.0) * 100.0

        v0 = w0 * (1.0 - float(p0) / 100.0) if p0 is not None else None
        v1 = w1 * (1.0 - float(p1) / 100.0) if p1 is not None else None
        real_v_chg = (((v1 / r1_real_u) / (v0 / r0)) - 1.0) * 100.0 if (v0 and v1) else None
        virgin_per_opinc = (v1 / op1) if (v1 is not None and op1 > 0) else None

        mda = mda_cos.get(t_str)
        wt_chg_pct = ((w1 / w0) - 1.0) * 100.0
        nom_rev_pct = ((r1 / r0) - 1.0) * 100.0
        mda_price_pct: Optional[float] = None
        mda_fx_pct: Optional[float] = None
        mda_org_vol_pct: Optional[float] = None
        mda_tot_vol_pct: Optional[float] = None
        mda_org_vol_int: Optional[float] = None
        mda_tot_vol_int: Optional[float] = None
        mda_pf_int: Optional[float] = None
        mda_unit_case_vol_pct: Optional[float] = None
        mda_unit_case_int: Optional[float] = None
        mda_sign_agrees: Optional[bool] = None
        if mda:
            mda_price_pct = round(_compound_pcts(mda["price"]), 1)
            mda_fx_pct = round(_compound_pcts(mda["fx"]), 1)
            mda_org_vol_pct = round(_compound_pcts(mda["vol"]), 1)
            tot_vol_seq = [float(v) + float(a) for v, a in zip(mda["vol"], mda["acq"])]
            mda_tot_vol_pct = round(_compound_pcts(tot_vol_seq), 1)
            mda_org_vol_int = round((((1.0 + wt_chg_pct / 100.0) / (1.0 + mda_org_vol_pct / 100.0)) - 1.0) * 100.0, 2)
            mda_tot_vol_int = round((((1.0 + wt_chg_pct / 100.0) / (1.0 + mda_tot_vol_pct / 100.0)) - 1.0) * 100.0, 2)
            pf_mult = (1.0 + mda_price_pct / 100.0) * (1.0 + mda_fx_pct / 100.0)
            real_rev_pf = ((1.0 + nom_rev_pct / 100.0) / pf_mult) - 1.0
            mda_pf_int = round((((1.0 + wt_chg_pct / 100.0) / (1.0 + real_rev_pf)) - 1.0) * 100.0, 2)
            if "unit_cases_2019_b" in mda and "unit_cases_2025_b" in mda:
                uc_pct = ((float(mda["unit_cases_2025_b"]) / float(mda["unit_cases_2019_b"])) - 1.0) * 100.0
                mda_unit_case_vol_pct = round(uc_pct, 2)
                mda_unit_case_int = round((((1.0 + wt_chg_pct / 100.0) / (1.0 + uc_pct / 100.0)) - 1.0) * 100.0, 2)
            primary_mda = mda_unit_case_int if mda_unit_case_int is not None else mda_org_vol_int
            mda_sign_agrees = (primary_mda > 0.0 and real_s_chg > 0.0) or (primary_mda < 0.0 and real_s_chg < 0.0)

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
                "sector_cpi_series_id": sect_sid,
                "sector_cpi_label": sect_lbl,
                "sector_cpi_window_chg_pct": round(((cpi_sect[y1] / cpi_sect[y0]) - 1.0) * 100.0, 1),
                "nominal_rev_chg_pct": round(nom_rev_pct, 2),
                "real_cpiu_rev_chg_pct": round(((r1_real_u / r0) - 1.0) * 100.0, 2),
                "real_food_rev_chg_pct": round(((r1_real_f / r0) - 1.0) * 100.0, 2),
                "real_sector_rev_chg_pct": round(((r1_real_s / r0) - 1.0) * 100.0, 2),
                "cpi_u_window_chg_pct": round(((cpi_u[y1] / cpi_u[y0]) - 1.0) * 100.0, 1),
                "food_cpi_window_chg_pct": round(((cpi_food[y1] / cpi_food[y0]) - 1.0) * 100.0, 1),
                "plastic_wt_chg_pct": round(wt_chg_pct, 2),
                "virgin_wt_chg_pct": round(((v1 / v0) - 1.0) * 100.0, 2) if (v0 and v1) else None,
                "latest_kg_per_1k_rev": round(nom1, 2),
                "nominal_kg_per_1k_chg_pct": round(nom_int_chg, 2),
                "real_cpiu_kg_per_1k_chg_pct": round(real_u_chg, 2),
                "real_food_kg_per_1k_chg_pct": round(real_f_chg, 2),
                "real_sector_kg_per_1k_chg_pct": round(real_s_chg, 2),
                "real_cpiu_virgin_per_1k_chg_pct": round(real_v_chg, 2) if real_v_chg is not None else None,
                "latest_virgin_t_per_1m_op_inc": round(virgin_per_opinc, 1) if virgin_per_opinc is not None else None,
                "decoupling_sign_flipped_by_cpiu": bool(nom_int_chg < 0.0 and real_u_chg > 0.0),
                "decoupling_sign_flipped_by_food_cpi": bool(nom_int_chg < 0.0 and real_f_chg > 0.0),
                "decoupling_sign_flipped_by_sector_cpi": bool(nom_int_chg < 0.0 and real_s_chg > 0.0),
                "mda_cum_pricing_pct": mda_price_pct,
                "mda_cum_fx_pct": mda_fx_pct,
                "mda_cum_org_vol_pct": mda_org_vol_pct,
                "mda_cum_tot_vol_pct": mda_tot_vol_pct,
                "mda_org_vol_intensity_chg_pct": mda_org_vol_int,
                "mda_tot_vol_intensity_chg_pct": mda_tot_vol_int,
                "mda_price_fx_deflated_intensity_chg_pct": mda_pf_int,
                "mda_unit_case_vol_chg_pct": mda_unit_case_vol_pct,
                "mda_unit_case_intensity_chg_pct": mda_unit_case_int,
                "mda_sign_agrees_with_sector_cpi": mda_sign_agrees,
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
    macro_context: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compare SEC FY2025 capital-adjusted returns against 2025-USD EPA SC-GHG damages."""
    sc = political_economy["epa_sc_ghg_2023"]
    gdp_defl_factor = float(sc.get("gdp_deflator_2020_to_2025_factor", 1.223616))
    cpi_factor = float(sc.get("cpi_u_2020_to_2025_factor", 1.243931))
    sc_co2_rates = sc.get("sc_co2_2025_usd_per_mt_by_discount_rate") or {
        "1.5%": {"usd_2020": 360.0, "usd_2025": round(360.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(360.0 * cpi_factor, 1)},
        "2.0%": {"usd_2020": 210.0, "usd_2025": round(210.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(210.0 * cpi_factor, 1)},
        "2.5%": {"usd_2020": 130.0, "usd_2025": round(130.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(130.0 * cpi_factor, 1)},
    }
    sc_ch4_rates = sc.get("sc_ch4_2025_usd_per_mt_by_discount_rate") or {
        "1.5%": {"usd_2020": 2700.0, "usd_2025": round(2700.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(2700.0 * cpi_factor, 1)},
        "2.0%": {"usd_2020": 2000.0, "usd_2025": round(2000.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(2000.0 * cpi_factor, 1)},
        "2.5%": {"usd_2020": 1600.0, "usd_2025": round(1600.0 * gdp_defl_factor, 1), "usd_2025_cpiu": round(1600.0 * cpi_factor, 1)},
    }
    sc_co2_25_usd25 = float(sc_co2_rates["2.0%"]["usd_2025"])
    sc_ch4_25_usd25 = float(sc_ch4_rates["2.0%"]["usd_2025"])
    sc_co2_25_cpiu = float(sc_co2_rates["2.0%"].get("usd_2025_cpiu", round(210.0 * cpi_factor, 1)))
    sc_ch4_25_cpiu = float(sc_ch4_rates["2.0%"].get("usd_2025_cpiu", round(2000.0 * cpi_factor, 1)))
    sc_co2_25_usd20 = float(sc_co2_rates["2.0%"]["usd_2020"])
    sc_ch4_25_usd20 = float(sc_ch4_rates["2.0%"]["usd_2020"])
    gwp = float(sc["ghgrp_ch4_gwp100"])

    convs = [c for c in sec_financials["companies"] if c["cohort"] == "converter"]
    cpgs = [c for c in sec_financials["companies"] if c["cohort"] == "cpg"]
    branded_cpgs = [c for c in cpgs if c["ticker"] not in ("WMT", "TGT")]
    retailers = [c for c in cpgs if c["ticker"] in ("WMT", "TGT")]
    wastes = downstream_economics["sec_waste_operators"]["companies"]
    waste3 = [w for w in wastes if w["ticker"] in ("WM", "RSG", "WCN")]
    cwst = [w for w in wastes if w["ticker"] == "CWST"]

    def _med_metric(group: Sequence[Mapping[str, Any]], key: str) -> Optional[float]:
        vals = [float(c["annuals"][-1][key]) for c in group if c["annuals"][-1].get(key) is not None]
        return round(statistics.median(vals), 2) if vals else None

    def _tier_row(layer: str, group: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
        rev_b = sum(float(c["annuals"][-1]["revenue_usd"]) for c in group) / 1e9
        op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in group) / 1e9
        rotic_valid_count = sum(1 for c in group if c["annuals"][-1].get("rotic_pct") is not None)
        return {
            "layer": layer,
            "company_count": len(group),
            "revenue_usd_b": round(rev_b, 2),
            "operating_income_usd_b": round(op_b, 2),
            "median_op_margin_pct": _med_metric(group, "operating_margin_pct"),
            "weighted_op_margin_pct": round((op_b / rev_b) * 100.0, 2) if rev_b > 0 else None,
            "median_ebitda_margin_pct": _med_metric(group, "ebitda_margin_pct"),
            "median_da_pct_rev": _med_metric(group, "da_pct_rev"),
            "median_capex_pct_rev": _med_metric(group, "capex_pct_rev"),
            "median_roic_pct": _med_metric(group, "roic_pct"),
            "median_rotic_pct": _med_metric(group, "rotic_pct"),
            "rotic_valid_count": rotic_valid_count,
            "median_ebita_tangible_ic_pct": _med_metric(group, "ebita_to_tangible_ic_pct"),
            "median_gw_intangibles_pct_assets": _med_metric(group, "gw_intangibles_pct_assets"),
            "median_ebit_net_ppe_pct": _med_metric(group, "ebit_to_net_ppe_pct"),
            "median_roa_ebit_pct": _med_metric(group, "roa_ebit_pct"),
        }

    conv_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in convs) / 1e9
    cpg_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in cpgs) / 1e9
    waste3_op_b = sum(float(c["annuals"][-1]["operating_income_usd"]) for c in waste3) / 1e9

    active_facs = [
        f
        for f in epa_facilities["facilities"]
        if float(f.get("fossil_co2e_mt") or 0.0) > 0.0 or float(f.get("biogenic_co2_mt") or 0.0) > 0.0
    ]
    matched_conv_facs = [f for f in active_facs if f.get("converter_ticker")]
    resin_facs = [f for f in active_facs if f["sector_label"] == "Plastics Resin Mfg"]
    plastic_pkg_facs = [f for f in active_facs if f["sector_label"] == "Plastics Packaging & Foam"]

    fac_fossil_mt = sum(float(f["fossil_co2e_mt"]) for f in active_facs)
    matched_conv_fossil_mt = sum(float(f["fossil_co2e_mt"]) for f in matched_conv_facs)
    resin_fossil_mt = sum(float(f["fossil_co2e_mt"]) for f in resin_facs)
    plastic_pkg_fossil_mt = sum(float(f["fossil_co2e_mt"]) for f in plastic_pkg_facs)

    msw23 = next(
        r for r in downstream_economics["epa_ghgrp_waste"]["yearly_by_subsector"] if int(r["year"]) == 2023 and int(r["subsector_id"]) == 22
    )
    lf_ch4_co2e_mt = float(msw23["methane_ch4_co2e_mt"])
    lf_co2_mt = float(msw23["fossil_co2_mt"])
    lf_phys_ch4_mt = lf_ch4_co2e_mt / gwp

    plants_ext_25_b = (fac_fossil_mt * sc_co2_25_usd25) / 1e9
    matched_conv_ext_25_b = (matched_conv_fossil_mt * sc_co2_25_usd25) / 1e9
    resin_ext_25_b = (resin_fossil_mt * sc_co2_25_usd25) / 1e9
    plants_sensitivity = {
        rate: round((fac_fossil_mt * float(vals["usd_2025"])) / 1e9, 2)
        for rate, vals in sc_co2_rates.items()
    }

    lf_ext_25_b = (lf_phys_ch4_mt * sc_ch4_25_usd25 + lf_co2_mt * sc_co2_25_usd25) / 1e9
    lf_ext_25_cpiu_b = (lf_phys_ch4_mt * sc_ch4_25_cpiu + lf_co2_mt * sc_co2_25_cpiu) / 1e9
    lf_ext_usd20_b = (lf_phys_ch4_mt * sc_ch4_25_usd20 + lf_co2_mt * sc_co2_25_usd20) / 1e9
    lf_sensitivity = {
        rate: round(
            (lf_phys_ch4_mt * float(sc_ch4_rates[rate]["usd_2025"]) + lf_co2_mt * float(sc_co2_rates[rate]["usd_2025"])) / 1e9,
            2,
        )
        for rate in sc_co2_rates
    }
    lf_naive_co2e_b = ((lf_ch4_co2e_mt + lf_co2_mt) * sc_co2_25_usd25) / 1e9

    nrel = downstream_economics["published_benchmarks"]["nrel_landfilled_plastics_2022"]
    eref_annual = downstream_economics["published_benchmarks"]["eref_landfill_tipping_fees"]["national_annual"]
    eref_18 = float(next(r["avg_tip_fee_usd_per_ton"] for r in eref_annual if int(r["year"]) == 2018))
    eref_24 = float(eref_annual[-1]["avg_tip_fee_usd_per_ton"])
    nrel_short_tons_kt = float(nrel["total_landfilled_kt"]) * MT_TO_SHORT_TON
    nrel_lost_b = float(nrel["estimated_lost_market_value_usd_billions"])
    nrel_tip_24_b = (nrel_short_tons_kt * 1000.0 * eref_24) / 1e9

    eref_nom_chg = ((eref_24 / eref_18) - 1.0) * 100.0
    cpi_u_ann = (macro_context or {}).get("bls_series", {}).get("CUUR0000SA0", {}).get("annual", {})
    cpi_18 = float(cpi_u_ann.get("2018", 251.107))
    cpi_24 = float(cpi_u_ann.get("2024", 313.689))
    eref_real_24_in_18_usd = eref_24 * (cpi_18 / cpi_24)
    eref_real_chg = ((eref_real_24_in_18_usd / eref_18) - 1.0) * 100.0

    return {
        "pricing_basis": (
            f"EPA Nov 2023 SC-GHG (2.0% discount rate), 2025 emission year updated to 2025 USD via BEA/WDI GDP Implicit Price Deflator "
            f"(${sc_co2_25_usd25:.1f}/t CO2, ${sc_ch4_25_usd25:,.1f}/t physical CH4; CPI-U sensitivity: ${sc_co2_25_cpiu:.1f}/t CO2, ${sc_ch4_25_cpiu:,.1f}/t CH4; "
            f"2020 USD: ${sc_co2_25_usd20:.0f}/t CO2, ${sc_ch4_25_usd20:,.0f}/t CH4); GHGRP AR4 CH4 GWP-100 = {gwp:.0f}"
        ),
        "sc_ghg_2025_usd_basis": {
            "deflator_method": "BEA/World Bank US GDP Implicit Price Deflator (NY.GDP.DEFL.ZS)",
            "sc_co2_2025_usd_per_mt": sc_co2_25_usd25,
            "sc_ch4_2025_usd_per_mt": sc_ch4_25_usd25,
            "sc_co2_2025_usd_cpiu": sc_co2_25_cpiu,
            "sc_ch4_2025_usd_cpiu": sc_ch4_25_cpiu,
            "sc_co2_2020_usd_per_mt": sc_co2_25_usd20,
            "sc_ch4_2020_usd_per_mt": sc_ch4_25_usd20,
            "gdp_deflator_factor": round(gdp_defl_factor, 4),
            "cpi_u_factor": round(cpi_factor, 4),
        },
        "value_chain_margins": [
            _tier_row("National Waste & Landfill Giants (WM, RSG, WCN)", waste3),
            _tier_row("Branded CPGs (ex-Retail)", branded_cpgs),
            _tier_row("Packaging Converters", convs),
            _tier_row("General Retailers (WMT, TGT)", retailers),
            _tier_row("Northeast MRF-Exposed Roll-Up (CWST, n=1)", cwst),
        ],
        "upstream_plants": {
            "active_facility_count": len(active_facs),
            "fossil_co2e_mmt": round(fac_fossil_mt / 1e6, 2),
            "climate_externality_2025_usd_b": round(plants_ext_25_b, 2),
            "climate_externality_2025_cpiu_usd_b": round((fac_fossil_mt * sc_co2_25_cpiu) / 1e9, 2),
            "climate_externality_sensitivity_usd_b": plants_sensitivity,
            "matched_converter_facility_count": len(matched_conv_facs),
            "matched_converter_fossil_mmt": round(matched_conv_fossil_mt / 1e6, 2),
            "matched_converter_externality_2025_usd_b": round(matched_conv_ext_25_b, 2),
            "converter_op_income_usd_b": round(conv_op_b, 2),
            "matched_converter_externality_to_profit_pct": round((matched_conv_ext_25_b / conv_op_b) * 100.0, 1),
            "resin_plant_count": len(resin_facs),
            "resin_plants_fossil_mmt": round(resin_fossil_mt / 1e6, 2),
            "resin_externality_2025_usd_b": round(resin_ext_25_b, 2),
            "plastic_pkg_mfg_fossil_mmt": round(plastic_pkg_fossil_mt / 1e6, 2),
            "resin_to_plastic_mfg_multiple": round(resin_fossil_mt / plastic_pkg_fossil_mt, 1) if plastic_pkg_fossil_mt > 0 else None,
            "scope_note": "EPA GHGRP captures Scope 1 direct combustion/process emissions only; purchased electricity (Scope 2) in downstream thermoforming and extrusion is excluded.",
        },
        "downstream_landfills": {
            "ch4_co2e_mmt": round(lf_ch4_co2e_mt / 1e6, 2),
            "physical_ch4_mmt": round(lf_phys_ch4_mt / 1e6, 3),
            "fossil_co2_mmt": round(lf_co2_mt / 1e6, 2),
            "gas_specific_externality_2025_usd_b": round(lf_ext_25_b, 2),
            "gas_specific_externality_2025_cpiu_usd_b": round(lf_ext_25_cpiu_b, 2),
            "gas_specific_externality_2020_usd_basis_b": round(lf_ext_usd20_b, 2),
            "gas_specific_sensitivity_usd_b": lf_sensitivity,
            "naive_gwp100_co2e_externality_usd_b": round(lf_naive_co2e_b, 2),
            "naive_overstatement_multiple": round(lf_naive_co2e_b / lf_ext_25_b, 2),
            "big3_waste_op_income_usd_b": round(waste3_op_b, 2),
            "entity_boundary_note": "EPA GHGRP covers all 1,333 public and private US MSW landfills; Big-3 SEC operating income covers WM, RSG, and WCN only and is shown as sector context rather than a matched firm denominator.",
        },
        "municipal_and_material_loss": {
            "nrel_landfilled_metric_kt": int(nrel["total_landfilled_kt"]),
            "nrel_landfilled_short_tons_kt": round(nrel_short_tons_kt, 1),
            "nrel_lost_plastic_value_2019_usd_b": round(nrel_lost_b, 2),
            "municipal_plastic_tipping_2024_usd_b": round(nrel_tip_24_b, 2),
            "eref_2024_tip_fee_usd_per_short_ton": round(eref_24, 2),
            "eref_tip_fee_nominal_chg_2018_2024_pct": round(eref_nom_chg, 1),
            "eref_tip_fee_real_cpiu_chg_2018_2024_pct": round(eref_real_chg, 1),
            "cpg_op_income_usd_b": round(cpg_op_b, 2),
        },
    }


def compute_pigouvian_and_bale_ratios(
    resin_rates: Mapping[str, Any],
    epa_fate: Mapping[str, Any],
    downstream_economics: Mapping[str, Any],
    political_economy: Mapping[str, Any],
    caa_schedules: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compute EPR-to-Bale value ratios, 2025-USD WARM manufacturing carbon multiples, and carbon leverage."""
    sc = political_economy["epa_sc_ghg_2023"]
    gdp_defl_factor = float(sc.get("gdp_deflator_2020_to_2025_factor", 1.223616))
    sc_co2_25_usd25 = float(
        (sc.get("sc_co2_2025_usd_per_mt_by_discount_rate") or {}).get("2.0%", {}).get(
            "usd_2025", float(sc["sc_co2_usd_per_mt"]["2025"]) * gdp_defl_factor
        )
    )
    warm = {r["material"]: r for r in downstream_economics["epa_warm_v16"]["materials"]}
    nrel = {p["polymer"]: p for p in downstream_economics["published_benchmarks"]["nrel_landfilled_plastics_2022"]["by_polymer"]}
    proc_cost = float(downstream_economics["published_benchmarks"]["nerc_mrf_blended_value"]["processing_cost_benchmarks"][1]["avg_processing_cost_usd_per_ton"])

    poly_ref_map: Dict[str, Mapping[str, Any]] = {
        r["polymer"]: r for r in (caa_schedules or {}).get("polymer_reference_rates", [])
    }
    sched_to_ref_col = {
        "california_2027": "ca_2027_all_in",
        "colorado_2027": "co_2027_final",
        "oregon_2027": "or_2027_final",
        "oregon_2027_base": "or_2027_base",
    }

    # (display_label, polymer_ref_key, resin_bucket_key, warm_material_key, nrel_key)
    resin_specs = [
        ("PET", "PET", "pet_bottles", "PET", "PET"),
        ("HDPE", "HDPE", "rigid_hdpe_pp", "HDPE", "HDPE"),
        ("PVC", "PVC", "ps_eps_pvc_other", None, "PVC"),
        ("LDPE / LLDPE Film", "LDPE/LLDPE", "flexible_film", "LDPE", "LDPE / LLDPE"),
        ("PP", "PP", "rigid_hdpe_pp", "PP", "PP"),
        ("PS / EPS", "PS", "ps_eps_pvc_other", "PS", "PS / EPS"),
        ("Compostable PLA (Rigid)", "PLA Rigid", "compostable", "PLA", None),
        ("Compostable PLA (Film)", "PLA Film", "compostable", "PLA", None),
    ]

    schedule_keys = ("california_2027", "colorado_2027", "oregon_2027", "oregon_2027_base")
    polymer_by_schedule: Dict[str, List[Dict[str, Any]]] = {}

    for skey in schedule_keys:
        sched_r = resin_rates["schedules"][skey]["rates_per_lb"]
        ref_col = sched_to_ref_col[skey]
        rows_for_sched: List[Dict[str, Any]] = []
        for label, ref_key, r_key, w_key, nrel_key in resin_specs:
            if ref_key and ref_key in poly_ref_map and ref_col in poly_ref_map[ref_key]:
                rate_lb = float(poly_ref_map[ref_key][ref_col])
            else:
                rate_lb = float(sched_r[r_key])
            usd_st = rate_lb * 2000.0
            usd_mt = rate_lb * 2204.6226

            warm_mfg_sr = None
            warm_rec_abs = None
            carbon_val_st = None
            implied_c_sr = None
            implied_c_rec = None
            epr_to_carbon = None
            if w_key and w_key in warm:
                sr_val = warm[w_key]["ghg_mtco2e_per_short_ton"].get("source_reduction")
                rec_val = warm[w_key]["recycle_minus_landfill_mtco2e"]
                if sr_val is not None and float(sr_val) != 0.0:
                    warm_mfg_sr = abs(float(sr_val))
                    carbon_val_st = round(warm_mfg_sr * sc_co2_25_usd25, 1)
                    implied_c_sr = round(usd_st / warm_mfg_sr, 1)
                    epr_to_carbon = round(usd_st / (warm_mfg_sr * sc_co2_25_usd25), 2)
                if rec_val is not None and float(rec_val) != 0.0:
                    warm_rec_abs = abs(float(rec_val))
                    implied_c_rec = round(usd_st / warm_rec_abs, 1)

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
                    "warm_mfg_carbon_mtco2e_per_st": round(warm_mfg_sr, 4) if warm_mfg_sr is not None else None,
                    "warm_rec_avoided_mtco2e_per_st": round(warm_rec_abs, 4) if warm_rec_abs is not None else None,
                    "carbon_value_2025_usd_per_st": carbon_val_st,
                    "implied_carbon_price_sr_usd": implied_c_sr,
                    "implied_carbon_price_rec_usd": implied_c_rec,
                    "epr_to_carbon_value_ratio": epr_to_carbon,
                    "epr_to_mrf_processing_ratio": round(usd_st / proc_cost, 2),
                }
            )
        polymer_by_schedule[skey] = rows_for_sched

    polymer_ratios = polymer_by_schedule["california_2027"]

    mf = {m["key"]: m for m in epa_fate["materials"]}
    total_cp_lf_kt = float(mf["total_cp"]["summary"]["landfilled_2018_kt"])
    stream_pairs: List[Tuple[str, float, Optional[str], Optional[str]]] = [
        ("Aluminum (C&P)", float(mf["aluminum"]["summary"]["landfilled_2018_kt"]), "Aluminum Cans", None),
        ("Paper & Paperboard", float(mf["paper_paperboard"]["summary"]["landfilled_2018_kt"]), "Corrugated Containers", None),
        ("Steel (C&P)", float(mf["steel"]["summary"]["landfilled_2018_kt"]), "Steel Cans", None),
        ("Plastic (C&P)", float(mf["plastic"]["summary"]["landfilled_2018_kt"]), "Mixed Plastics", None),
        ("Glass (C&P)", float(mf["glass"]["summary"]["landfilled_2018_kt"]), "Glass", None),
        ("Wood (C&P Pallets/Crates)", float(mf["wood"]["summary"]["landfilled_2018_kt"]), None, "Industrial pallets/crates; excluded from curbside MRF carbon denominator"),
        ("Other Packaging", float(mf["other"]["summary"]["landfilled_2018_kt"]), None, "Residual C&P stream; no matched WARM v16 factor"),
    ]
    curbside_lf_kt = sum(kt for _, kt, wk, _ in stream_pairs if wk is not None)
    tot_c_opp = sum(kt * abs(float(warm[wk]["recycle_minus_landfill_mtco2e"])) for _, kt, wk, _ in stream_pairs if wk is not None)

    carbon_leverage: List[Dict[str, Any]] = []
    for label, kt, wk, excl_note in stream_pairs:
        total_mass_pct = (kt / total_cp_lf_kt) * 100.0
        if wk is None:
            carbon_leverage.append(
                {
                    "stream": label,
                    "landfilled_2018_kt": kt,
                    "landfill_mass_share_of_total_cp_pct": round(total_mass_pct, 1),
                    "landfill_mass_share_pct": round(total_mass_pct, 1),
                    "modeled_curbside_mass_share_pct": None,
                    "avoided_mtco2e_per_st": None,
                    "uncaptured_mmtco2e_per_yr": None,
                    "carbon_opp_share_pct": None,
                    "carbon_to_mass_leverage": None,
                    "energy_saved_mmbtu_per_st": None,
                    "mmbtu_per_mtco2e": None,
                    "excluded_reason": excl_note,
                }
            )
            continue

        c_per_t = abs(float(warm[wk]["recycle_minus_landfill_mtco2e"]))
        e_per_t = abs(
            float(warm[wk]["energy_mmbtu_per_short_ton"]["recycling"])
            - float(warm[wk]["energy_mmbtu_per_short_ton"]["landfilling"])
        )
        curb_mass_pct = (kt / curbside_lf_kt) * 100.0
        c_pct = ((kt * c_per_t) / tot_c_opp) * 100.0
        carbon_leverage.append(
            {
                "stream": label,
                "landfilled_2018_kt": kt,
                "landfill_mass_share_of_total_cp_pct": round(total_mass_pct, 1),
                "landfill_mass_share_pct": round(curb_mass_pct, 1),
                "modeled_curbside_mass_share_pct": round(curb_mass_pct, 1),
                "avoided_mtco2e_per_st": round(c_per_t, 2),
                "uncaptured_mmtco2e_per_yr": round((kt * 1000.0 * c_per_t) / 1e6, 2),
                "carbon_opp_share_pct": round(c_pct, 1),
                "carbon_to_mass_leverage": round(c_pct / curb_mass_pct, 2),
                "energy_saved_mmbtu_per_st": round(e_per_t, 1),
                "mmbtu_per_mtco2e": round(e_per_t / c_per_t, 1),
                "excluded_reason": None,
            }
        )

    return {
        "total_cp_landfilled_2018_kt": total_cp_lf_kt,
        "modeled_curbside_landfilled_2018_kt": curbside_lf_kt,
        "modeled_curbside_share_of_total_cp_pct": round((curbside_lf_kt / total_cp_lf_kt) * 100.0, 1),
        "polymer_pigouvian_ratios": polymer_ratios,
        "polymer_pigouvian_by_schedule": polymer_by_schedule,
        "stream_carbon_leverage": carbon_leverage,
    }


def compute_mrf_macro_correlations(
    downstream_economics: Mapping[str, Any],
    macro_context: Mapping[str, Any],
) -> Dict[str, Any]:
    """Cross-correlate NERC quarterly MRF values against BLS commodity PPIs (levels and first differences)."""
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

    def _q_num(qstr: str) -> int:
        yr_s, q_s = qstr.split("-Q")
        return int(yr_s) * 4 + int(q_s)

    q_gaps = [_q_num(valid[i]["quarter"]) - _q_num(valid[i - 1]["quarter"]) for i in range(1, len(valid))]
    ex23_idx = [i for i, g in enumerate(q_gaps) if g < 5]
    adj_idx = [i for i, g in enumerate(q_gaps) if g == 1]

    d_net_all = [net_v[i] - net_v[i - 1] for i in range(1, len(net_v))]
    d_net_ex23 = [d_net_all[i] for i in ex23_idx]
    d_net_norm = [d_net_all[i] / q_gaps[i] for i in ex23_idx]
    d_net_adj = [d_net_all[i] for i in adj_idx]

    def _stats_pair(key: str) -> Dict[str, Optional[float]]:
        ys = [float(r[key]) for r in valid]
        d_ys_all = [ys[i] - ys[i - 1] for i in range(1, len(ys))]
        d_ys_ex23 = [d_ys_all[i] for i in ex23_idx]
        d_ys_norm = [d_ys_all[i] / q_gaps[i] for i in ex23_idx]
        d_ys_adj = [d_ys_all[i] for i in adj_idx]
        r_lvl, p_lvl = _pearson_with_p(net_v, ys)
        r_diff, p_diff = _pearson_with_p(d_net_ex23, d_ys_ex23)
        r_norm, p_norm = _pearson_with_p(d_net_norm, d_ys_norm)
        r_adj, p_adj = _pearson_with_p(d_net_adj, d_ys_adj)
        return {
            "r": r_lvl,
            "p_value": p_lvl,
            "r_diff": r_diff,
            "p_diff": p_diff,
            "r_diff_norm": r_norm,
            "p_diff_norm": p_norm,
            "r_diff_adj": r_adj,
            "p_diff_adj": p_adj,
        }

    st_occ = _stats_pair("ppi_wastepaper_wpu0912")
    st_res = _stats_pair("ppi_plastic_resin_wpu066")
    st_box = _stats_pair("ppi_corrugated_box_wpu091503")
    st_oil = _stats_pair("ppi_crude_oil_wpu0561")

    corrs = {
        "quarter_count": len(valid),
        "diff_pair_count_ex_2023_gap": len(ex23_idx),
        "diff_pair_count_strictly_adjacent": len(adj_idx),
        "sample_note": (
            f"n = {len(valid)} published NERC quarters (2023 omitted, not interpolated). Earlier 2020-2022 and 2024 "
            f"releases reflect 2-to-4-quarter semi-annual/skipped spacing, leaving {len(adj_idx)} strictly adjacent "
            f"1-quarter pairs within the {len(ex23_idx)} ex-2023-gap intervals. Both unscaled differences and "
            f"per-quarter normalized rates (dX / dq) are reported."
        ),
        "r_mrf_net_vs_wastepaper_wpu0912": st_occ["r"],
        "p_mrf_net_vs_wastepaper_wpu0912": st_occ["p_value"],
        "r_diff_mrf_net_vs_wastepaper_wpu0912": st_occ["r_diff"],
        "p_diff_mrf_net_vs_wastepaper_wpu0912": st_occ["p_diff"],
        "r_diff_norm_mrf_net_vs_wastepaper_wpu0912": st_occ["r_diff_norm"],
        "p_diff_norm_mrf_net_vs_wastepaper_wpu0912": st_occ["p_diff_norm"],
        "r_diff_adj_mrf_net_vs_wastepaper_wpu0912": st_occ["r_diff_adj"],
        "p_diff_adj_mrf_net_vs_wastepaper_wpu0912": st_occ["p_diff_adj"],
        "r_mrf_net_vs_plastic_resin_wpu066": st_res["r"],
        "p_mrf_net_vs_plastic_resin_wpu066": st_res["p_value"],
        "r_diff_mrf_net_vs_plastic_resin_wpu066": st_res["r_diff"],
        "p_diff_mrf_net_vs_plastic_resin_wpu066": st_res["p_diff"],
        "r_diff_norm_mrf_net_vs_plastic_resin_wpu066": st_res["r_diff_norm"],
        "p_diff_norm_mrf_net_vs_plastic_resin_wpu066": st_res["p_diff_norm"],
        "r_diff_adj_mrf_net_vs_plastic_resin_wpu066": st_res["r_diff_adj"],
        "p_diff_adj_mrf_net_vs_plastic_resin_wpu066": st_res["p_diff_adj"],
        "r_mrf_net_vs_corrugated_wpu091503": st_box["r"],
        "p_mrf_net_vs_corrugated_wpu091503": st_box["p_value"],
        "r_mrf_net_vs_crude_oil_wpu0561": st_oil["r"],
        "p_mrf_net_vs_crude_oil_wpu0561": st_oil["p_value"],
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

    ten_cent_states = [s for s in drs["states"] if s["deposit_cents"] == 10 and s.get("rate_2025_pct") is not None]
    ten_cent_ex_ct = [s for s in ten_cent_states if s["state_abbr"] != "CT"]
    five_cent_states = [s for s in drs["states"] if s["deposit_cents"] == 5 and s.get("rate_2025_pct") is not None]
    ct = next(s for s in drs["states"] if s["state_abbr"] == "CT")

    def _pop_weighted(group: Sequence[Mapping[str, Any]]) -> Optional[float]:
        tot_p = sum(float(s.get("population_2024") or 0) for s in group)
        if tot_p <= 0:
            return None
        return round(sum(float(s["rate_2025_pct"]) * float(s["population_2024"]) for s in group) / tot_p, 1)

    return {
        "deposit_vs_non_deposit": {
            "on_deposit_avg_pct": drs["national_comparison"]["on_deposit_avg_recycling_pct"],
            "non_deposit_avg_pct": drs["national_comparison"]["non_deposit_avg_recycling_pct"],
            "capture_multiple": round(
                drs["national_comparison"]["on_deposit_avg_recycling_pct"]
                / drs["national_comparison"]["non_deposit_avg_recycling_pct"],
                2,
            ),
            "ten_cent_states_avg_2025_pct": round(statistics.mean(s["rate_2025_pct"] for s in ten_cent_states), 1) if ten_cent_states else None,
            "ten_cent_ex_ct_avg_2025_pct": round(statistics.mean(s["rate_2025_pct"] for s in ten_cent_ex_ct), 1) if ten_cent_ex_ct else None,
            "ten_cent_pop_weighted_2025_pct": _pop_weighted(ten_cent_states),
            "five_cent_states_avg_2025_pct": round(statistics.mean(s["rate_2025_pct"] for s in five_cent_states), 1) if five_cent_states else None,
            "five_cent_pop_weighted_2025_pct": _pop_weighted(five_cent_states),
            "connecticut_before_after_2023_to_2025": {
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
    caa_schedules: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compute the full suite of cross-dataset normalized metrics and econometric tests."""
    return {
        "macro_decoupling": compute_macro_decoupling_panel(epa_fate, macro_context),
        "cpg_real_decoupling": compute_cpg_real_decoupling_panel(
            emf_cpg, sec_financials, macro_context, resin_rates, political_economy=political_economy
        ),
        "externality_ledger": compute_externality_ledger(
            sec_financials, epa_facilities, downstream_economics, political_economy, macro_context=macro_context
        ),
        "pigouvian_and_bale_ratios": compute_pigouvian_and_bale_ratios(
            resin_rates, epa_fate, downstream_economics, political_economy, caa_schedules=caa_schedules
        ),
        "mrf_macro_correlations": compute_mrf_macro_correlations(downstream_economics, macro_context),
        "policy_incentives": compute_policy_incentive_comparison(political_economy),
    }
