"""Build Conner Kupferberg's empirical academic working paper (HTML, PDF, and DOCX)
strictly from reconciled EcoMetrics JSON datasets and analytical modules.
"""

from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Dict, List

from jinja2 import BaseLoader, Environment
import pymupdf

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from packagingco_insights.analysis.epr_economics import (
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    compare_packaging_swap,
)
from paper.charts import fmt_half_up, generate_all_svg_figures

PAPER_DIR = REPO_ROOT / "paper"
REAL_DIR = REPO_ROOT / "web" / "public" / "data" / "real"
WEB_PAPER_DIR = REPO_ROOT / "web" / "public" / "paper"

PDF_NAME = "Kupferberg_2026_US_Packaging_Political_Economy.pdf"
DOCX_NAME = "Kupferberg_2026_US_Packaging_Political_Economy.docx"

CHROME_EXE = Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe")
PANDOC_EXE = Path(r"C:\Program Files\Pandoc\pandoc.exe")

BRAND_GUARD_RE = re.compile(
    r"\b(" + "".join(["re", "nw"]) + "|" + "".join(["sil", "vera"]) + r")\b",
    re.IGNORECASE,
)


def _load_real(name: str) -> Dict[str, Any]:
    return json.loads((REAL_DIR / name).read_text(encoding="utf-8"))


def _short_cpg(ticker: str, name: str) -> str:
    overrides = {
        "KO": "The Coca-Cola Company",
        "PEP": "PepsiCo, Inc.",
        "CL": "Colgate-Palmolive Company",
        "WMT": "Walmart Inc.",
        "SBUX": "Starbucks Corporation",
        "MDLZ": "Mondelez International",
        "KDP": "Keurig Dr Pepper Inc.",
        "MKC": "McCormick & Company Inc.",
        "TGT": "Target Corporation",
    }
    return overrides.get(ticker, name)


def _fmt_pval(p: float | None) -> str:
    if p is None:
        return "n/a"
    if p < 0.0001:
        return "p < 0.0001"
    return f"p = {p:.4f}"


def _fmt_rate(v: float) -> str:
    return f"-${abs(v):.2f}" if v < 0 else f"${v:.2f}"


def build_context() -> Dict[str, Any]:
    emf = _load_real("emf_cpg.json")
    sec = _load_real("sec_financials.json")
    epa = _load_real("epa_facilities.json")
    fate = _load_real("epa_packaging_fate.json")
    downstream = _load_real("downstream_economics.json")
    macro = _load_real("macro_context.json")
    policy = _load_real("political_economy.json")
    composite = _load_real("composite_metrics.json")
    caa = _load_real("caa_epr_schedules.json")
    catalog = _load_real("sources_catalog.json")

    svgs = generate_all_svg_figures()

    # Macro decoupling summary (arc + full-series log-linear OLS)
    macro_d = composite["macro_decoupling"]
    macro_sum = macro_d["summary"]
    mats_fate = {m["key"]: m for m in fate["materials"]}
    incap = {r["material"]: r for r in macro_d["incremental_capture_1980_2018"]}

    mat_labels = {
        "total_cp": "Total Containers & Packaging",
        "paper_paperboard": "Paper & Paperboard",
        "plastic": "Plastic (Packaging Only)",
        "glass": "Glass",
        "aluminum": "Aluminum",
        "wood": "Wood (Pallets & Crates)",
        "steel": "Steel",
    }
    elasticity_rows = []
    w60 = {r["material"]: r for r in macro_d["windows"]["1960-2018"]["materials"]}
    w80 = {r["material"]: r for r in macro_d["windows"]["1980-2018"]["materials"]}
    w00 = {r["material"]: r for r in macro_d["windows"]["2000-2018"]["materials"]}
    for k in ("total_cp", "paper_paperboard", "plastic", "aluminum", "glass", "steel", "wood"):
        s = mats_fate[k]["summary"]
        elasticity_rows.append(
            {
                "key": k,
                "label": mat_labels[k],
                "gen_2018_kt": int(round(s["generation_2018_kt"])),
                "rec_rate_2018": s["recycling_rate_2018_pct"],
                "lf_2018_kt": int(round(s["landfilled_2018_kt"])),
                "e60_gen": w60[k]["e_gen_gdp"],
                "e60_lf": w60[k]["e_lf_gdp"],
                "e60_lf_ols": w60[k]["e_lf_gdp_ols"],
                "e80_lf": w80[k]["e_lf_gdp"],
                "e80_lf_ols": w80[k]["e_lf_gdp_ols"],
                "e80_lf_ols_se": w80[k]["e_lf_gdp_ols_se"],
                "e00_gen": w00[k]["e_gen_gdp"],
                "e00_lf": w00[k]["e_lf_gdp"],
                "e00_lf_ols": w00[k]["e_lf_gdp_ols"],
                "e00_lf_ols_se": w00[k]["e_lf_gdp_ols_se"],
                "e00_lf_ols_r2": w00[k]["e_lf_gdp_ols_r2"],
                "e00_cons": w00[k]["e_gen_household_cons"],
            }
        )

    # EMF cohorts & compostable share
    tot_emf_w = sum(float(c["latest_weight_mt"]) for c in emf["companies"])
    comp_emf_w = sum(
        float(c["latest_weight_mt"]) * (float(c["resin_mix"]["compostable_pct"]) / 100.0)
        for c in emf["companies"]
        if c.get("portfolio_disclosed") and c.get("resin_mix")
    )
    comp_emf_share = (comp_emf_w / tot_emf_w) * 100.0 if tot_emf_w > 0 else 0.0
    cpg_dec = composite["cpg_real_decoupling"]
    panel = [
        {**r, "display_name": _short_cpg(r["ticker"], r["company_name"])}
        for r in cpg_dec["cpi_deflated_cpg_panel"]
    ]
    panel_by_ticker = {r["ticker"]: r for r in panel}
    flipped_cpiu_count = sum(1 for r in panel if r["decoupling_sign_flipped_by_cpiu"])
    flipped_sector_count = sum(1 for r in panel if r["decoupling_sign_flipped_by_sector_cpi"])
    flipped_sector_tickers = [r["ticker"] for r in panel if r["decoupling_sign_flipped_by_sector_cpi"]]

    # KO physical volume cross-check from SEC Form 10-K (30.3B -> 33.8B unit cases, 2019-2025)
    ko_row = panel_by_ticker["KO"]
    ko_unit_case_chg_pct = ((33.8 / 30.3) - 1.0) * 100.0
    ko_phys_per_case_chg_pct = (
        ((1.0 + ko_row["plastic_wt_chg_pct"] / 100.0) / (33.8 / 30.3)) - 1.0
    ) * 100.0

    # Externality ledger & 5-tier value chain profitability
    ledger = composite["externality_ledger"]
    margins = ledger["value_chain_margins"]
    margin_by_prefix = {m["layer"].split(" (")[0]: m for m in margins}
    up = ledger["upstream_plants"]
    lf = ledger["downstream_landfills"]
    muni = ledger["municipal_and_material_loss"]
    sc = policy["epa_sc_ghg_2023"]
    sc_co2_rates = sc["sc_co2_2025_usd_per_mt_by_discount_rate"]
    sc_ch4_rates = sc["sc_ch4_2025_usd_per_mt_by_discount_rate"]
    sc_basis = ledger["sc_ghg_2025_usd_basis"]

    # Polymer schedules (including distinct verbatim PLA Rigid & PLA Film rows)
    pig = composite["pigouvian_and_bale_ratios"]
    ca_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["california_2027"]}
    co_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["colorado_2027"]}
    or_fin_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["oregon_2027"]}
    or_base_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["oregon_2027_base"]}
    polymer_table_rows = []
    for pname in (
        "PET",
        "HDPE",
        "PVC",
        "LDPE / LLDPE Film",
        "PP",
        "PS / EPS",
        "Compostable PLA (Rigid)",
        "Compostable PLA (Film)",
    ):
        ca_r, co_r, orf_r, orb_r = ca_poly[pname], co_poly[pname], or_fin_poly[pname], or_base_poly[pname]
        polymer_table_rows.append(
            {
                "polymer": pname,
                "nrel_kt": ca_r["nrel_landfilled_kt"],
                "bale_mid": ca_r["nrel_bale_midpoint_usd_per_mt"],
                "cval_st": ca_r["carbon_value_2025_usd_per_st"],
                "ca_rate": ca_r["rate_usd_per_lb"],
                "ca_cx": ca_r["epr_to_carbon_value_ratio"],
                "co_rate": co_r["rate_usd_per_lb"],
                "co_bx": co_r["epr_to_bale_value_ratio"],
                "co_cx": co_r["epr_to_carbon_value_ratio"],
                "or_fin_rate": orf_r["rate_usd_per_lb"],
                "or_fin_bx": orf_r["epr_to_bale_value_ratio"],
                "or_fin_cx": orf_r["epr_to_carbon_value_ratio"],
                "or_base_rate": orb_r["rate_usd_per_lb"],
                "or_base_cx": orb_r["epr_to_carbon_value_ratio"],
            }
        )

    # Landed TCO swap modeling across 3 canonical transitions (600 mi, $3.25/mi, 1M units)
    swap_specs = [
        ("EPS Foam Shipper -> Nestable Molded Fiber", "rigid_foam_shipper", "nestable_fiber_shipper"),
        ("Virgin PP Tub -> Uncoated Molded Fiber Tub", "virgin_pp_container", "pcr_paperboard_container"),
        ("Flint Glass Bottle -> 12 oz Aluminum Can", "glass_bottle_standard", "aluminum_can_standard"),
    ]
    tco_param_rows = []
    for label, inc_k, alt_k in swap_specs:
        inc_s, alt_s = PACKAGING_ARCHETYPES[inc_k], PACKAGING_ARCHETYPES[alt_k]
        tco_param_rows.append(
            {
                "transition": label,
                "inc_name": inc_s.name.replace(" (Incumbent)", ""),
                "alt_name": alt_s.name.replace(" (Alternative)", ""),
                "inc_bom": inc_s.unit_bom_usd,
                "alt_bom": alt_s.unit_bom_usd,
                "inc_wt_g": round(inc_s.unit_weight_kg * 1000.0, 0),
                "alt_wt_g": round(alt_s.unit_weight_kg * 1000.0, 0),
                "inc_pallet": inc_s.units_per_pallet,
                "alt_pallet": alt_s.units_per_pallet,
                "inc_pcr": inc_s.recycled_content_pct,
                "alt_pcr": alt_s.recycled_content_pct,
                "inc_co2": inc_s.co2e_kg_per_unit,
                "alt_co2": alt_s.co2e_kg_per_unit,
            }
        )

    swap_rows = []
    for label, inc_k, alt_k in swap_specs:
        inc_s, alt_s = PACKAGING_ARCHETYPES[inc_k], PACKAGING_ARCHETYPES[alt_k]
        for jkey, jlabel in [
            ("california_2027", "CA 2027"),
            ("colorado_2027", "CO 2027"),
            ("oregon_2027", "OR 2027 Final"),
        ]:
            res = compare_packaging_swap(inc_s, alt_s, 600.0, 3.25, 1_000_000, jkey, True, 0.0)
            be = res["breakeven"]
            be_str = (
                "0 mi (Origin)"
                if be["status"] == "cheaper_at_origin"
                else (f"{be['breakeven_miles']:,.0f} mi" if be["breakeven_miles"] is not None else "No breakeven")
            )
            swap_rows.append(
                {
                    "swap": label,
                    "jurisdiction": jlabel,
                    "inc_tco": round(res["incumbent"]["landed_tco_per_1k"], 2),
                    "alt_tco": round(res["alternative"]["landed_tco_per_1k"], 2),
                    "savings_1k": round(res["net_savings_per_1k"], 2),
                    "co2_red_pct": round(res["co2e_reduction_pct"], 1),
                    "breakeven": be_str,
                    "breakeven_miles_raw": be["breakeven_miles"],
                }
            )

    # Cold-chain functional equivalence sensitivity (+0.40 gel/liner cost, 0.70 kg, 160/pallet)
    eps_inc = PACKAGING_ARCHETYPES["rigid_foam_shipper"]
    fiber_base = PACKAGING_ARCHETYPES["nestable_fiber_shipper"]
    fiber_cold_stress = replace(fiber_base, unit_bom_usd=3.25, unit_weight_kg=0.70, units_per_pallet=160)
    cold_stress = {}
    for jkey, jshort in [("california_2027", "ca"), ("colorado_2027", "co"), ("oregon_2027", "or")]:
        r_stress = compare_packaging_swap(eps_inc, fiber_cold_stress, 600.0, 3.25, 1_000_000, jkey, True, 0.0)
        cold_stress[jshort] = {
            "savings_1k": round(r_stress["net_savings_per_1k"], 2),
            "breakeven_mi": round(r_stress["breakeven"]["breakeven_miles"] or 0.0, 0),
        }

    # PP #5 Tub -> Molded Fiber origin check (CA) + Foodserviceware sensitivity (CO $0.35/lb, OR Final $0.43/lb)
    pp_inc = PACKAGING_ARCHETYPES["virgin_pp_container"]
    fiber_tub_alt = PACKAGING_ARCHETYPES["pcr_paperboard_container"]
    pp_ca_origin = compare_packaging_swap(pp_inc, fiber_tub_alt, 0.0, 3.25, 1_000_000, "california_2027", True, 0.0)
    pp_ca_origin_save = round(pp_ca_origin["net_savings_per_1k"], 2)
    fsw_tub = {}
    for jkey, jshort, fsw_rate in [("colorado_2027", "co", 0.35), ("oregon_2027", "or", 0.43)]:
        sched = PUBLIC_EPR_SCHEDULES[jkey]
        fsw_sched = replace(sched, base_rates_per_lb={**sched.base_rates_per_lb, "Paper Packaging": fsw_rate})
        r_base = compare_packaging_swap(pp_inc, fiber_tub_alt, 600.0, 3.25, 1_000_000, jkey, True, 0.0)
        r_mod = compare_packaging_swap(pp_inc, fiber_tub_alt, 600.0, 3.25, 1_000_000, jkey, True, 0.0, schedule_override=fsw_sched)
        r_nomod = compare_packaging_swap(pp_inc, fiber_tub_alt, 600.0, 3.25, 1_000_000, jkey, False, 0.0, schedule_override=fsw_sched)
        fsw_tub[jshort] = {
            "savings_1k": round(r_mod["net_savings_per_1k"], 2),
            "epr_increase_1k": round(r_mod["alternative"]["epr_per_1k"] - r_mod["incumbent"]["epr_per_1k"], 2),
            "swing_vs_carton_1k": round(r_base["net_savings_per_1k"] - r_mod["net_savings_per_1k"], 2),
            "breakeven_mi": round(r_mod["breakeven"]["breakeven_miles"] or 0.0, 0),
            "nomod_epr_increase_1k": round(r_nomod["alternative"]["epr_per_1k"] - r_nomod["incumbent"]["epr_per_1k"], 2),
            "nomod_savings_1k": round(r_nomod["net_savings_per_1k"], 2),
            "nomod_breakeven_mi": round(r_nomod["breakeven"]["breakeven_miles"] or 0.0, 0),
        }

    # Ordered Glass -> Aluminum range summary (no reversed range)
    glass_alu_rows = swap_rows[6:9]
    glass_min = min(glass_alu_rows, key=lambda r: r["savings_1k"])
    glass_max = max(glass_alu_rows, key=lambda r: r["savings_1k"])
    glass_mid = next(r for r in glass_alu_rows if r["jurisdiction"].startswith("CA"))

    # MRF stats & NREL share check
    mrf = composite["mrf_macro_correlations"]
    mrf_corr = mrf["correlations"]
    mrf_qs = mrf["quarters"]
    mrf_peak = max(mrf_qs, key=lambda q: q["with_residuals_usd_per_ton"])
    mrf_latest = mrf_qs[-1]
    eref_annual = downstream["published_benchmarks"]["eref_landfill_tipping_fees"]["national_annual"]

    pol_dep = composite["policy_incentives"]["deposit_vs_non_deposit"]
    pol_epr = composite["policy_incentives"]["epr_legislation"]
    nrel = downstream["published_benchmarks"]["nrel_landfilled_plastics_2022"]
    trp = downstream["published_benchmarks"]["trp_residential_capture_2024"]
    oc = macro_d["us_offshoring_check"]

    # Big-3 Waste vs Converters ROIC & ROTIC spreads
    big3_m = margin_by_prefix["National Waste & Landfill Giants"]
    brand_m = margin_by_prefix["Branded CPGs"]
    conv_m = margin_by_prefix["Packaging Converters"]
    retail_m = margin_by_prefix["General Retailers"]
    cwst_m = margin_by_prefix["Northeast MRF-Exposed Roll-Up"]
    roic_big3_vs_conv_pct = ((big3_m["median_roic_pct"] / conv_m["median_roic_pct"]) - 1.0) * 100.0
    rotic_big3_vs_conv_pct = ((big3_m["median_rotic_pct"] / conv_m["median_rotic_pct"]) - 1.0) * 100.0
    mi_erosion = policy["us_deposit_systems"]["mi_real_deposit_erosion"]
    mda_not_reported = policy.get("sec_10k_mda_volume_pricing", {}).get("not_reported_notes", {})
    mda_agree_count = sum(1 for r in panel if r.get("mda_sign_agrees_with_sector_cpi") is True)
    mda_reported_count = sum(1 for r in panel if r.get("mda_org_vol_intensity_chg_pct") is not None)

    return {
        "emf": emf,
        "sec": sec,
        "epa": epa,
        "fate": fate,
        "downstream": downstream,
        "macro": macro,
        "policy": policy,
        "composite": composite,
        "caa": caa,
        "catalog": catalog,
        "svgs": svgs,
        "macro_sum": macro_sum,
        "macro_d": macro_d,
        "mats_fate": mats_fate,
        "incap": incap,
        "w00": w00,
        "w80": w80,
        "elasticity_rows": elasticity_rows,
        "oc_1990": oc[0],
        "oc_latest": oc[-1],
        "cpg_dec": cpg_dec,
        "all_sig": cpg_dec["consistent_2018_2025"]["all_signatories"],
        "brands_only": cpg_dec["consistent_2018_2025"]["brands_and_retailers_only"],
        "panel": panel,
        "panel_by_ticker": panel_by_ticker,
        "panel_count": len(panel),
        "flipped_cpiu_count": flipped_cpiu_count,
        "flipped_sector_count": flipped_sector_count,
        "flipped_sector_tickers": ", ".join(flipped_sector_tickers),
        "ko_row": ko_row,
        "ko_unit_case_chg_pct": round(ko_unit_case_chg_pct, 2),
        "ko_phys_per_case_chg_pct": round(ko_phys_per_case_chg_pct, 2),
        "sec_cpg_count": sum(1 for c in sec["companies"] if c["cohort"] == "cpg"),
        "sec_conv_count": sum(1 for c in sec["companies"] if c["cohort"] == "converter"),
        "sec_waste_count": downstream["sec_waste_operators"]["company_count"],
        "tot_emf_mt": round(tot_emf_w, 1),
        "comp_emf_mt": round(comp_emf_w, 1),
        "comp_emf_share_pct": round(comp_emf_share, 4),
        "ledger": ledger,
        "margins": margins,
        "big3_m": big3_m,
        "brand_m": brand_m,
        "conv_m": conv_m,
        "retail_m": retail_m,
        "cwst_m": cwst_m,
        "roic_big3_vs_conv_pct": round(roic_big3_vs_conv_pct, 1),
        "up": up,
        "lf": lf,
        "muni": muni,
        "sc": sc,
        "sc_basis": sc_basis,
        "sc_co2_rates": sc_co2_rates,
        "sc_ch4_rates": sc_ch4_rates,
        "pig": pig,
        "polymer_table_rows": polymer_table_rows,
        "ca_poly": ca_poly,
        "co_poly": co_poly,
        "or_fin_poly": or_fin_poly,
        "or_base_poly": or_base_poly,
        "tco_param_rows": tco_param_rows,
        "swap_rows": swap_rows,
        "cold_stress": cold_stress,
        "pp_ca_origin_save": pp_ca_origin_save,
        "fsw_tub": fsw_tub,
        "glass_min": glass_min,
        "glass_max": glass_max,
        "glass_mid": glass_mid,
        "mrf": mrf,
        "mrf_corr": mrf_corr,
        "mrf_peak": mrf_peak,
        "mrf_latest": mrf_latest,
        "eref_18": eref_annual[0]["avg_tip_fee_usd_per_ton"],
        "eref_24": eref_annual[-1]["avg_tip_fee_usd_per_ton"],
        "pol_dep": pol_dep,
        "pol_epr": pol_epr,
        "mi_erosion": mi_erosion,
        "nrel": nrel,
        "trp": trp,
        "roic_big3_vs_conv_pct": round(roic_big3_vs_conv_pct, 1),
        "rotic_big3_vs_conv_pct": round(rotic_big3_vs_conv_pct, 1),
        "mda_agree_count": mda_agree_count,
        "mda_reported_count": mda_reported_count,
        "mda_not_reported": mda_not_reported,
        "fmt_half_up": fmt_half_up,
        "fmt_pval": _fmt_pval,
        "fmt_rate": _fmt_rate,
    }


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>The Political Economy of U.S. Packaging Waste: Split Incentives, Unpriced Externalities, and the 2027 Statutory Pricing Regime</title>
<style>
  @page {
    size: letter;
    margin: 0.78in 0.78in 0.82in 0.78in;
    @top-left {
      content: "Kupferberg (2026) | Political Economy of U.S. Packaging Waste (v2.1)";
      font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
      font-size: 7.4pt;
      color: #64748B;
      border-bottom: 0.5pt solid #CBD5E1;
      padding-bottom: 4pt;
      margin-bottom: 9pt;
      white-space: nowrap;
    }
    @top-right {
      content: "Working Paper 2.1";
      font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
      font-size: 7.4pt;
      color: #64748B;
      border-bottom: 0.5pt solid #CBD5E1;
      padding-bottom: 4pt;
      margin-bottom: 9pt;
      white-space: nowrap;
    }
    @bottom-center {
      content: counter(page);
      font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
      font-size: 8.5pt;
      color: #475569;
    }
  }
  @page :first {
    @top-left { content: none; border-bottom: none; }
    @top-right { content: none; border-bottom: none; }
  }

  * { box-sizing: border-box; }
  body {
    font-family: 'Georgia', 'Times New Roman', Times, serif;
    font-size: 9.6pt;
    line-height: 1.46;
    color: #1E293B;
    margin: 0;
    padding: 0;
  }

  .header-block {
    border-bottom: 1.5pt solid #0F172A;
    padding-bottom: 9pt;
    margin-bottom: 8pt;
  }
  .doc-kicker {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.6pt;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: #0F766E;
    margin-bottom: 4pt;
  }
  h1.title {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 16pt;
    line-height: 1.2;
    font-weight: 700;
    color: #0F172A;
    margin: 0 0 6pt 0;
  }
  .author-meta {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 9pt;
    color: #334155;
    margin-bottom: 4pt;
  }
  .author-name { font-weight: 600; color: #0F172A; }
  .meta-line {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.6pt;
    color: #64748B;
    line-height: 1.38;
  }

  .disclosure-box {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.5pt;
    line-height: 1.36;
    color: #475569;
    background: #F8FAFC;
    border: 0.5pt solid #CBD5E1;
    padding: 5pt 8pt;
    margin: 0 0 8pt 0;
  }

  .abstract-box {
    background: #F8FAFC;
    border-left: 3pt solid #0F766E;
    padding: 8pt 11pt;
    margin: 8pt 0 9pt 0;
    break-inside: avoid;
  }
  .abstract-title {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.1pt;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: #0F766E;
    margin: 0 0 3pt 0;
  }
  .abstract-box p {
    margin: 0;
    font-size: 8.75pt;
    line-height: 1.39;
    text-align: justify;
  }

  .findings-box {
    border: 0.75pt solid #CBD5E1;
    background: #FFFFFF;
    padding: 7.5pt 11pt;
    margin: 0 0 11pt 0;
    break-inside: avoid;
  }
  .findings-box h3 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.1pt;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: #0F172A;
    margin: 0 0 4pt 0;
  }
  .findings-box ol {
    margin: 0;
    padding-left: 15pt;
    font-size: 8.25pt;
    line-height: 1.34;
  }
  .findings-box li { margin-bottom: 2.5pt; }

  h2 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 11.6pt;
    font-weight: 700;
    color: #0F172A;
    border-bottom: 0.75pt solid #E2E8F0;
    padding-bottom: 3pt;
    margin: 15pt 0 7pt 0;
    break-after: avoid;
    page-break-after: avoid;
  }
  h3 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 10pt;
    font-weight: 600;
    color: #0F172A;
    margin: 10pt 0 4.5pt 0;
    break-after: avoid;
    page-break-after: avoid;
  }
  p {
    margin: 0 0 7pt 0;
    text-align: justify;
    hyphens: auto;
  }

  .equation {
    display: flex;
    justify-content: space-between;
    align-items: center;
    background: #F8FAFC;
    border: 0.5pt solid #E2E8F0;
    padding: 6.5pt 10pt;
    margin: 7.5pt 0;
    font-family: 'Cambria Math', 'Georgia', serif;
    font-size: 9.2pt;
    break-inside: avoid;
  }
  .eq-body { flex: 1; text-align: center; color: #0F172A; line-height: 1.25; }
  .eq-num {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8pt;
    color: #64748B;
    margin-left: 10pt;
  }
  .frac {
    display: inline-flex;
    flex-direction: column;
    align-items: center;
    vertical-align: middle;
    margin: 0 2.5pt;
    font-size: 8.6pt;
  }
  .frac .fnum {
    border-bottom: 0.7pt solid #0F172A;
    padding: 0 3pt 1pt 3pt;
    line-height: 1.15;
  }
  .frac .fden {
    padding: 1pt 3pt 0 3pt;
    line-height: 1.15;
  }

  figure {
    margin: 10pt 0 12pt 0;
    padding: 7.5pt 8pt 6pt 8pt;
    border: 0.6pt solid #E2E8F0;
    background: #FFFFFF;
    break-inside: avoid;
    page-break-inside: avoid;
  }
  .fig-label {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.4pt;
    font-weight: 700;
    color: #0F172A;
    margin-bottom: 4pt;
  }
  figcaption {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.65pt;
    line-height: 1.36;
    color: #475569;
    margin-top: 5pt;
  }

  .table-wrap {
    margin: 10pt 0 12pt 0;
    break-inside: avoid;
    page-break-inside: avoid;
  }
  .table-caption {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.4pt;
    font-weight: 700;
    color: #0F172A;
    margin-bottom: 4pt;
    break-after: avoid;
  }
  .table-note {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.3pt;
    line-height: 1.34;
    color: #475569;
    margin-top: 4pt;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.25pt;
    font-variant-numeric: tabular-nums;
    border-top: 1.4pt solid #0F172A;
    border-bottom: 1.4pt solid #0F172A;
  }
  thead th {
    text-align: left;
    font-weight: 600;
    color: #0F172A;
    padding: 3.8pt 2.8pt;
    border-bottom: 0.8pt solid #334155;
    background: #F8FAFC;
    vertical-align: bottom;
  }
  thead th.num, tbody td.num { text-align: right; }
  tbody td {
    padding: 3.1pt 2.8pt;
    border-bottom: 0.4pt solid #E2E8F0;
    color: #1E293B;
    vertical-align: top;
  }
  tbody tr:last-child td { border-bottom: none; }
  tbody tr.emph td { font-weight: 600; background: #F8FAFC; }
  .amber { color: #B45309; font-weight: 600; }
  .teal { color: #0F766E; font-weight: 600; }

  .refs {
    font-size: 8pt;
    line-height: 1.38;
    padding-left: 16pt;
    text-indent: -16pt;
  }
  .refs p { margin-bottom: 4pt; text-align: left; }
  a { color: #0F766E; text-decoration: none; }
</style>
</head>
<body>

<div class="header-block">
  <div class="doc-kicker">Empirical Working Paper &middot; Environmental Economics &amp; Industrial Organization</div>
  <h1 class="title">The Political Economy of U.S. Packaging Waste: Split Incentives, Unpriced Externalities, and the 2027 Statutory Pricing Regime</h1>
  <div class="author-meta"><span class="author-name">Conner Kupferberg</span> &middot; Independent Researcher (<a href="mailto:connerkup@gmail.com">connerkup@gmail.com</a>)</div>
  <div class="meta-line">
    <strong>Version:</strong> Working Paper 2.1 (December 2026) &middot;
    <strong>JEL Codes:</strong> Q53, Q58, L65, H23, D22 &middot;
    <strong>Code &amp; Data:</strong> <a href="https://github.com/connerkup/ecometrics">github.com/connerkup/ecometrics</a> &middot;
    <strong>Interactive Audit:</strong> <a href="https://ecometrics.connerkupferberg.com/">ecometrics.connerkupferberg.com</a><br/>
    <strong>Keywords:</strong> Extended Producer Responsibility, Plastic Packaging, Social Cost of Greenhouse Gases, Tinbergen's Rule, Deposit Return Systems, Material Recovery Facilities
  </div>
</div>

<div class="disclosure-box">
  <strong>Funding and Conflict of Interest Disclosure:</strong> This working paper is independent research and received no corporate, foundation, or external funding. The author works professionally in the sustainable packaging sector. All empirical metrics derive exclusively from public federal, corporate, and statutory filings reproducible via the accompanying open-source repository; Section 7.3 unit-level transitions represent stylized parametric sensitivity scenarios rather than proprietary commercial quotes.
</div>

<div class="abstract-box">
  <div class="abstract-title">Abstract</div>
  <p>Between 1960 and 2018, the United States expanded real GDP by {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% while decoupling packaging landfill mass for paperboard and ferrous steel; paperboard landfilled per $1 billion of real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% after 1980, whereas packaging plastic landfilled per unit of output rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% ({{ "%.1f"|format(mats_fate.plastic.summary.recycling_rate_2018_pct) }}% packaging recycling vs. {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% for paperboard; economy-wide, post-consumer plastic waste across both packaging and non-packaging goods reaches {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }}M metric tonnes landfilled at ~5% recycling). Why did U.S. markets clear fiber and steel packaging while leaving plastic disposal unpriced? Linking {{ catalog.sources|length }} federal, corporate, and statutory datasets across {{ emf.company_count }} Ellen MacArthur Foundation (EMF) signatories, {{ sec.company_count + sec_waste_count }} SEC EDGAR 10-K/20-F filers, {{ up.active_facility_count }} active EPA GHGRP industrial plants, 1,333 municipal landfills, and {{ caa.total_published_line_items }} Circular Action Alliance (CAA) 2027 Extended Producer Responsibility (EPR) rate items establishes four empirical results. First, deflating SEC revenues by sector-matched U.S. BLS CPI indices flips {{ flipped_sector_count }} of {{ panel_count }} major U.S. consumer brands ({{ flipped_sector_tickers }}) from apparent packaging intensity cuts to real increases ({{ flipped_cpiu_count }} of {{ panel_count }} under uniform CPI-U), matching Form 10-K constant-currency volume disclosures across all {{ mda_reported_count }} consolidated reporters ({{ mda_agree_count }}/{{ mda_reported_count }} sign concordance, including Coca-Cola at +{{ "%.2f"|format(ko_phys_per_case_chg_pct) }}% per unit case). Second, adjusting FY2025 SEC GAAP operating margins for capital intensity and acquisition intangibles across five separated tiers shows Big-3 landfill operators earn {{ fmt_half_up(big3_m.median_op_margin_pct, 1) }}% EBIT and {{ fmt_half_up(big3_m.median_ebitda_margin_pct, 1) }}% EBITDA margins ({{ fmt_half_up(big3_m.median_roic_pct, 1) }}% ROIC, {{ "%.2f"|format(big3_m.median_rotic_pct) }}% Tangible ROIC), out-earning converters ({{ fmt_half_up(conv_m.median_roic_pct, 1) }}% ROIC, {{ "%.2f"|format(conv_m.median_rotic_pct) }}% ROTIC) by {{ "%.1f"|format(rotic_big3_vs_conv_pct) }}% on tangible capital, while quarterly MRF net bale value tracks spot recovered paper (r = {{ "%.2f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}; ex-gap unscaled diff r = {{ "%.2f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}; per-quarter normalized r = {{ "%.2f"|format(mrf_corr.r_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}, n = {{ mrf_corr.diff_pair_count_ex_2023_gap }}) and fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/t against ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/t sorting costs. Third, valuing EPA Nov 2023 social costs at a 2.0% discount rate updated to 2025 USD via EPA-standard GDP implicit price deflators (${{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }}/t CO2, ${{ "%.1f"|format(sc_basis.sc_ch4_2025_usd_per_mt) }}/t CH4) shows matched Scope 1 damages of ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B across {{ up.matched_converter_facility_count }} converter-owned plants ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of EBIT) and ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B across U.S. landfills. Fourth, evaluated through Tinbergen's Rule, 2027 CAA cost-recovery dues diverge sharply across states and misalign with upstream carbon damages, taxing unrecyclable PLA above PET (consistent with lacking MRF sortation at {{ "%.4f"|format(comp_emf_share_pct) }}% adoption, yet {{ "%.2f"|format(or_fin_poly['Compostable PLA (Rigid)'].epr_to_carbon_value_ratio) }}x-{{ "%.2f"|format(or_base_poly['Compostable PLA (Film)'].epr_to_carbon_value_ratio) }}x above Oregon manufacturing carbon damages).</p>
</div>

<div class="findings-box">
  <h3>Summary of Core Empirical Findings</h3>
  <ol>
    <li><strong>The 58-Year Substrate Split (Containers &amp; Packaging):</strong> Since 1980, recycling absorbed {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% of new paperboard generation (removing {{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons from landfills), while {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of incremental plastic packaging tonnage entered landfills (yielding {{ "%.1f"|format(mats_fate.plastic.summary.recycling_rate_2018_pct) }}% packaging recovery, distinct from NREL's ~5% economy-wide plastic rate).</li>
    <li><strong>Inflation Illusion &amp; 10-K Volume Corroboration:</strong> Among {{ panel_count }} public U.S. CPGs with matched multi-year 10-K and EMF disclosures, sector-matched BLS CPI deflation flips {{ flipped_sector_count }} brands ({{ flipped_sector_tickers }}) to worsening real packaging intensity ({{ flipped_cpiu_count }} under uniform CPI-U), corroborated across all {{ mda_reported_count }} firms reporting consolidated 10-K volume/traffic drivers ({{ mda_agree_count }}/{{ mda_reported_count }} sign agreement, including McCormick +{{ "%.1f"|format(panel_by_ticker.MKC.mda_org_vol_intensity_chg_pct) }}% organic).</li>
    <li><strong>Tangible Capital Profitability &amp; MRF Exposure:</strong> Separating retailers ({{ fmt_half_up(retail_m.median_roic_pct, 1) }}% ROIC, {{ fmt_half_up(retail_m.median_op_margin_pct, 1) }}% EBIT) from branded CPGs ({{ fmt_half_up(brand_m.median_roic_pct, 1) }}% ROIC, {{ fmt_half_up(brand_m.median_op_margin_pct, 1) }}% EBIT) and stripping M&amp;A goodwill and intangibles expands Big-3 landfills' advantage over converters from +{{ "%.1f"|format(roic_big3_vs_conv_pct) }}% ROIC ({{ fmt_half_up(big3_m.median_roic_pct, 1) }}% vs. {{ fmt_half_up(conv_m.median_roic_pct, 1) }}%) to +{{ "%.1f"|format(rotic_big3_vs_conv_pct) }}% Tangible ROIC ({{ "%.2f"|format(big3_m.median_rotic_pct) }}% vs. {{ "%.2f"|format(conv_m.median_rotic_pct) }}%), while MRF resale tracks Wastepaper PPI in both unscaled (r = {{ "%.2f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}, p = 0.018) and per-quarter normalized (r = {{ "%.2f"|format(mrf_corr.r_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}, p = 0.005) differences.</li>
    <li><strong>Entity-Matched Scope 1 Carbon &amp; Climate Asymmetry:</strong> Removing 71 zero-emission EPA sites isolates {{ up.active_facility_count }} active plants (${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B Scope 1 damages at 2.0%, 2025 USD via GDP deflator), with {{ up.resin_plant_count }} chemical resin plants emitting {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x the Scope 1 CO2e of downstream plastic converters (which rely heavily on unmeasured Scope 2 grid electricity).</li>
    <li><strong>Policy Calibration &amp; Tinbergen Trade-Offs:</strong> Ten-cent bottle deposits average {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% redemption excluding Connecticut ({{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}% all-in) versus {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% without deposits, yet Michigan's nominal 10c deposit has lost {{ "%.1f"|format(mi_erosion.real_erosion_pct|abs) }}% of its 1978 real value; meanwhile 2027 CAA MRF cost-recovery schedules impose {{ "%.2f"|format(co_poly['Compostable PLA (Rigid)'].epr_to_carbon_value_ratio) }}x to {{ "%.2f"|format(co_poly['PS / EPS'].epr_to_carbon_value_ratio) }}x manufacturing carbon multiples across bio-polymers and EPS (reaching {{ "%.2f"|format(or_fin_poly['Compostable PLA (Rigid)'].epr_to_carbon_value_ratio) }}x-{{ "%.2f"|format(or_base_poly['Compostable PLA (Film)'].epr_to_carbon_value_ratio) }}x on PLA in Oregon and {{ "%.2f"|format(co_poly['PS / EPS'].epr_to_carbon_value_ratio) }}x on EPS in Colorado).</li>
  </ol>
</div>

<h2>1. Introduction and the Split-Incentive Puzzle</h2>
<p>Over nearly six decades, the United States demonstrated that rising aggregate consumption need not expand municipal landfill tonnage proportionally across all packaging materials. Following a 1980 peak, total U.S. containers and packaging (C&amp;P) mass buried in landfills declined {{ "%.1f"|format(mats_fate.total_cp.summary.landfilled_vs_peak_pct|abs) }}% by 2018 even as real GDP grew {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% from 1960 onward. Within the federal C&amp;P boundary (U.S. EPA, 2020), corrugated cardboard achieved an {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% recovery rate and steel cans reached {{ "%.1f"|format(mats_fate.steel.summary.recycling_rate_2018_pct) }}%, while packaging plastics reached only {{ "%.1f"|format(mats_fate.plastic.summary.recycling_rate_2018_pct) }}% recycling with {{ "{:,}".format(mats_fate.plastic.summary.landfilled_2018_kt|int) }} thousand short tons ({{ "%.2f"|format(mats_fate.plastic.summary.landfilled_2018_kt / 1000.0) }}M st) landfilled in 2018. Within EPA SMM's own consistent 2018 top-down inventory across all municipal solid waste (MSW) plastics (including durable goods and nondurables alongside packaging, totaling {{ "%.2f"|format(fate.us_all_msw_plastics_2018_generated_kt / 1000.0) }}M st generated and {{ "%.2f"|format(fate.us_all_msw_plastics_2018_landfilled_kt / 1000.0) }}M st landfilled at {{ "%.1f"|format(fate.us_all_msw_plastics_2018_recycling_rate_pct) }}% recycling), packaging represents {{ "%.1f"|format(fate.packaging_share_of_epa_landfilled_plastics_2018_pct) }}% of landfilled MSW plastic ({{ "%.1f"|format(fate.packaging_share_of_epa_generated_plastics_2018_pct) }}% of generation). Bottom-up regional waste-characterization audits by the National Renewable Energy Laboratory (NREL) yield a still larger economy-wide plastic inventory of ~44.0M metric tonnes (48.5M st) generated and {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }}M metric tonnes ({{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }}M short tons, {{ "%.1f"|format(nrel.landfilled_share_pct) }}% of total plastic waste) landfilled at ~{{ "%.0f"|format(nrel.recycled_share_pct) }}% recovery (Milbrandt et al., 2022), exceeding EPA SMM's resin mass-balance totals because field waste audits capture unattributed commercial and non-packaging streams.</p>

<p>This paper evaluates why voluntary corporate commitments and decentralized municipal collection failed to clear plastic packaging loops and how newly enacted U.S. Extended Producer Responsibility (EPR) statutes alter the economic equilibrium starting in 2027. Rather than treating packaging waste as household apathy or an undifferentiated sustainability failure, the empirical record reveals a textbook split-incentive market failure. Consumer Packaged Goods (CPG) firms and packaging converters capture private unit-cost, shelf-life barrier, and freight cube savings when adopting flexible films, foamed polystyrene, and lightweight polyolefins. Municipal Material Recovery Facilities (MRFs) and local governments absorb contamination penalties and volatile secondary scrap revenue when those formats enter residential carts, while capital-intensive landfill operators monetize scarce permitted airspace at superior returns on capital relative to converters.</p>

<h3>1.1 Relation to the Environmental Economics Literature</h3>
<p>This study bridges the theoretical solid-waste literature of the 1990s and 2000s with new institutional datasets released ahead of 2027 state EPR enforcement. Theoretical work by Palmer and Walls (1997), Palmer, Sigman, and Walls (1997), and Walls and Palmer (2001) proved that neither downstream disposal fees nor recycled-content standards alone achieve first-best source reduction and recycling; optimal waste policy requires a Pigouvian tax at production paired with a recovery subsidy (equivalent to the two-part deposit-refund mechanism generalized by Fullerton and Wolverton, 2000). Calcott and Walls (2000, 2005) further demonstrated that uniform downstream disposal charges fail to induce upstream Design for Environment (DfE) unless fee modulation directly reflects transaction costs in secondary sorting markets. Without material-specific differentiation, producers over-supply non-recyclable multi-material composites whose sorting costs exceed scrap values.</p>

<p>On the household and municipal margin, Fullerton and Kinnaman (1995, 1996) showed both theoretically and empirically in Charlottesville, Virginia, that unit-based household disposal fees induce illicit dumping alongside modest weight reductions unless clean return channels carry positive financial value. Kinnaman (2006) and Kinnaman, Shinkuma, and Yamamoto (2014) formalized the social cost frontier for municipal curbside recycling, showing that mandatory collection of low-value materials can destroy welfare when sorting and hauling costs exceed avoided landfill damages and scrap revenue. We test these predictions empirically across the modern U.S. value chain and evaluate the first October 2026 statutory fee cards published by Circular Action Alliance (CAA) through Tinbergen's (1952) target-instrument principle: because state EPR dues are legally calibrated to recover municipal MRF and collection deficits rather than price Scope 1 manufacturing carbon, a single statutory schedule cannot simultaneously clear both policy objectives without explicit carbon-indexed instruments.</p>

<h2>2. Data Architecture, Measurement Definitions, and Methodology</h2>
<p>All quantitative claims derive from reproducible ingestion scripts compiled into a 13-table analytical warehouse (see repository <code>scripts/</code> and <code>src/packagingco_insights/</code>). No confidential firm records, paid consultant forecasts, or interpolated missing quarters are used. Table 1 documents the scope, period, and harmonization boundary for each primary source.</p>

<div class="table-wrap">
  <div class="table-caption">Table 1. Primary Empirical Data Sources and Normalization Boundaries</div>
  <table>
    <thead>
      <tr>
        <th style="width:24%">Source &amp; System of Record</th>
        <th style="width:36%">Empirical Scope &amp; Observations</th>
        <th style="width:14%">Period</th>
        <th style="width:26%">Key Harmonization Applied</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong>EMF Global Commitment</strong></td>
        <td>{{ emf.company_count }} disclosing signatories (weight, PCR %, D4R %, recyclable %, 17-resin portfolio mix)</td>
        <td>2018-2025</td>
        <td>Trailing zero-placeholder scrubbing; merger cohort separation; 17-to-6 resin crosswalk</td>
      </tr>
      <tr>
        <td><strong>SEC EDGAR XBRL 10-K/20-F</strong></td>
        <td>{{ sec.company_count + sec_waste_count }} public issuers ({{ sec_conv_count }} converters, 8 branded CPGs, 2 retailers, {{ sec_waste_count }} waste operators)</td>
        <td>2018-2025</td>
        <td>Exact EMF year join; extracts D&amp;A, CapEx, total debt, cash, equity, and assets for ROIC &amp; EBITDA</td>
      </tr>
      <tr>
        <td><strong>US EPA GHGRP (Plants &amp; Landfills)</strong></td>
        <td>{{ up.active_facility_count }} active US plants (71 zero sites excluded); 1,333 MSW landfills (Subpart HH)</td>
        <td>2019-2023</td>
        <td>Scope 1 direct only; separates fossil CO2e from BIO-CO2; separates AR4 CH4 CO2e (GWP=25)</td>
      </tr>
      <tr>
        <td><strong>US EPA SMM &amp; WARM v16</strong></td>
        <td>8 C&amp;P material fate tables (packaging only); 12 WARM v16 packaging GHG &amp; energy factors</td>
        <td>1960-2018; 2023</td>
        <td>Curbside denominator excludes Wood (6,780 kt) &amp; Other (270 kt); pure mfg SR carbon value</td>
      </tr>
      <tr>
        <td><strong>World Bank, OWID &amp; BLS APIs</strong></td>
        <td>Real GDP, NY.GDP.DEFL.ZS GDP deflator, OWID trade CO2; 9 monthly PPI/CPI series</td>
        <td>1960-2025</td>
        <td>CPI-U plus 4 sector CPI deflators (Food Home, FAFH, Core Goods, Personal Care)</td>
      </tr>
      <tr>
        <td><strong>NERC, EREF, NREL &amp; TRP</strong></td>
        <td>{{ mrf_corr.quarter_count }} MRF quarters; EREF gate rates; NREL 7 all-plastic polymers; TRP 2024 audit</td>
        <td>2018-2025</td>
        <td>2023 gap omitted (ex-gap n={{ mrf_corr.diff_pair_count_ex_2023_gap }}); NREL economy-wide MT kept distinct from EPA C&amp;P</td>
      </tr>
      <tr>
        <td><strong>EPA SC-GHG &amp; CAA 2027 Schedules</strong></td>
        <td>Nov 2023 SC-CO2/SC-CH4 (1.5%/2.0%/2.5%); {{ caa.total_published_line_items }} CAA line items; 10 DRS states; Census 2024</td>
        <td>2023-2027</td>
        <td>2020-to-2025 USD via EPA-standard GDP deflator (1.2236x; CPI-U 1.2439x sensitivity); verbatim PDFs</td>
      </tr>
    </tbody>
  </table>
  <div class="table-note">Notes: All datasets are open-access institutional releases stored as validated static JSON/DuckDB artifacts. Packaging-only C&amp;P counts (EPA SMM) are maintained strictly distinct from economy-wide post-consumer plastic totals (NREL).</div>
</div>

<h3>2.1 Macroeconomic Elasticities and Deflated Intensity</h3>
<p>To measure long-run decoupling across substrates <em>m</em> without inducing spurious Kronmal (1993) ratio-vs-ratio correlations, we compute exact two-point log-arc elasticities of packaging generation <em>G<sub>m,t</sub></em> and landfill disposal <em>L<sub>m,t</sub></em> with respect to constant-2015 USD GDP <em>Y<sub>t</sub></em> over intervals [<em>t</em><sub>0</sub>, <em>t</em><sub>1</sub>], and validate endpoint sensitivity against full-series log-linear ordinary least squares regressions ln(<em>Z<sub>m,t</sub></em>) = &alpha;<sub>m</sub> + &beta;<sub>m</sub> ln(<em>Y<sub>t</sub></em>) + <em>u<sub>m,t</sub></em>:</p>

<div class="equation">
  <div class="eq-body">
    &epsilon;<sub>m</sub><sup>gen,Y</sup> = <span class="frac"><span class="fnum">ln(G<sub>m,t1</sub> / G<sub>m,t0</sub>)</span><span class="fden">ln(Y<sub>t1</sub> / Y<sub>t0</sub>)</span></span>, &nbsp;&nbsp;&nbsp;
    &epsilon;<sub>m</sub><sup>lf,Y</sup> = <span class="frac"><span class="fnum">ln(L<sub>m,t1</sub> / L<sub>m,t0</sub>)</span><span class="fden">ln(Y<sub>t1</sub> / Y<sub>t0</sub>)</span></span>, &nbsp;&nbsp;&nbsp;
    ln(L<sub>m,t</sub>) = &alpha;<sub>m</sub> + &beta;<sub>m</sub><sup>OLS</sup> ln(Y<sub>t</sub>) + u<sub>m,t</sub>
  </div>
  <div class="eq-num">(1)</div>
</div>

<p>Elasticities above unity indicate faster-than-GDP material expansion, values between zero and unity reflect relative decoupling, and negative values indicate absolute decoupling. For public CPGs observed over firm-specific windows [<em>y</em><sub>0</sub>, <em>y</em><sub>1</sub>], real inflation-adjusted packaging intensity <em>I<sub>i,y1</sub><sup>real</sup></em> (kg plastic per $1,000 constant-dollar sales) is evaluated across both headline CPI-U (<em>CUUR0000SA0</em>) and sector-matched BLS CPI indices <em>P<sub>i,t</sub><sup>sect</sup></em> (Food at Home for packaged foods/beverages, Food Away From Home for foodservice, Personal Care for home/personal care, Core Goods ex-food/energy for general merchandise retail, and CPI-U for mixed grocery retail):</p>

<div class="equation">
  <div class="eq-body">
    I<sub>i,y1</sub><sup>real</sup> = <span class="frac"><span class="fnum">W<sub>i,y1</sub></span><span class="fden">R<sub>i,y1</sub> &middot; (P<sub>i,y0</sub> / P<sub>i,y1</sub>)</span></span>, &nbsp;&nbsp;&nbsp;
    &Delta;%I<sub>i</sub><sup>real</sup> = <span style="font-size:13pt;vertical-align:middle">(</span> <span class="frac"><span class="fnum">I<sub>i,y1</sub><sup>real</sup></span><span class="fden">I<sub>i,y0</sub><sup>nom</sup></span></span> &minus; 1 <span style="font-size:13pt;vertical-align:middle">)</span> &times; 100
  </div>
  <div class="eq-num">(2)</div>
</div>

<h3>2.2 Gas-Specific Social Cost Accounting and CAA Statutory Valuation</h3>
<p>EPA GHGRP reports facility methane in CO<sub>2</sub>-equivalent units using IPCC AR4 GWP-100 = 25. Valuing AR4 CH<sub>4</sub> CO<sub>2</sub>e directly at SC-CO<sub>2</sub> substantially overstates landfill damages under EPA's central 2.0% near-term Ramsey discount rate: because atmospheric CO<sub>2</sub> persists across centuries while CH<sub>4</sub> decays over roughly a decade, a low 2.0% discount rate weights long-lived CO<sub>2</sub> damages heavily, yielding SC-CH<sub>4</sub>/SC-CO<sub>2</sub> = $2,000/$210 = 9.52 (far below GWP-100 = 25; at higher 2.5% discounting, near-term CH<sub>4</sub> forcing raises the ratio to 12.31 versus 7.50 at 1.5%). We therefore recover physical methane tonnes <em>M<sub>CH4</sub></em> = <em>E<sub>CH4,CO2e</sub></em> / 25, then apply EPA Nov 2023 gas-specific valuations updated from 2020 USD to 2025 USD following EPA's standard GDP implicit price deflator practice via World Bank/BEA series <em>NY.GDP.DEFL.ZS</em> (&phi;<sub>GDP</sub> = {{ "%.4f"|format(sc_basis.gdp_deflator_factor) }}, giving ${{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }}/MT CO<sub>2</sub> and ${{ "%.1f"|format(sc_basis.sc_ch4_2025_usd_per_mt) }}/MT CH<sub>4</sub> at 2.0%; CPI-U factor {{ "%.4f"|format(sc_basis.cpi_u_factor) }} is retained as sensitivity, +1.66%):</p>

<div class="equation">
  <div class="eq-body">
    D<sub>2025</sub><sup>2.0%</sup> = M<sub>CO2</sub> &middot; (210 &middot; &phi;<sub>GDP</sub>) + <span class="frac"><span class="fnum">E<sub>CH4,CO2e</sub></span><span class="fden">25</span></span> &middot; (2,000 &middot; &phi;<sub>GDP</sub>) = M<sub>CO2</sub> &middot; ${{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }} + M<sub>CH4</sub> &middot; ${{ "%.1f"|format(sc_basis.sc_ch4_2025_usd_per_mt) }}
  </div>
  <div class="eq-num">(3)</div>
</div>

<p>For statutory EPR exposure, effective California SB 54 fees isolate the non-modulatable +$0.29/lb flat plastic surcharges (+$0.03/lb Reuse + $0.26/lb PPMF) plus $0.001/plastic component, while Colorado Final dues, Washington Startup dues, and Oregon negative reserve credits hold eco-modulation neutral:</p>

<div class="equation">
  <div class="eq-body">
    r<sub>CA,eff</sub>(c) = min(r<sub>base</sub>, 0.29) + max(0, r<sub>base</sub> &minus; 0.29) &middot; f<sub>eco</sub>(PCR, D4R), &nbsp;&nbsp;&nbsp;
    Fee<sub>CA</sub> = LB &middot; r<sub>CA,eff</sub> + 0.001 &middot; Units<sub>plastic</sub>
  </div>
  <div class="eq-num">(4)</div>
</div>

<p>Finally, to avoid conflating MRF sorting costs with upstream WARM factors or crediting compostable PLA for anaerobic non-decay in landfills, polymer carbon internalization divides annual EPR dues per short ton by pure WARM v16 manufacturing carbon intensity (|GHGRP<sub>SR</sub>| &middot; ${{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }}/MT) and NREL bale midpoints:</p>

<div class="equation">
  <div class="eq-body">
    &rho;<sub>p,j</sub><sup>C</sup> = <span class="frac"><span class="fnum">2,000 &middot; r<sub>p,j</sub></span><span class="fden">|WARM<sub>p,SR</sub>| &middot; SC-CO<sub>2,2025</sub></span></span>, &nbsp;&nbsp;&nbsp;
    &rho;<sub>p,j</sub><sup>scrap</sup> = <span class="frac"><span class="fnum">2,204.62 &middot; r<sub>p,j</sub></span><span class="fden">Price<sub>p,NREL</sub></span></span>
  </div>
  <div class="eq-num">(5)</div>
</div>

<h2>3. Fifty-Eight Years of Packaging Divergence (1960-2018)</h2>
<p>EPA Sustainable Materials Management (SMM) Containers and Packaging tables crossed with World Bank real GDP (World Bank, 2025) refute the premise that economic expansion mechanically inflates packaging disposal across all substrates. Per-capita U.S. containers and packaging generation peaked in {{ macro_sum.cp_peak_year }} at {{ "%.1f"|format(macro_sum.cp_peak_lb_per_capita) }} lb per person per year and fell thereafter. From 1980 to 2018, while U.S. real GDP grew {{ "%.1f"|format(macro_d.windows['1980-2018'].real_gdp_growth_pct) }}%, paperboard landfilled per $1B real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% ({{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons net removed from landfills via {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% incremental recycling capture). Plastic packaging moved oppositely: recycling absorbed only {{ "%.1f"|format(incap.plastic.incremental_capture_pct) }}% of post-1980 plastic generation growth, sending {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of every new ton to landfills and raising plastic packaging landfilled per $1B GDP by {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% (Figure 1, plotted on a proportional calendar-year axis).</p>

<figure>
  <div class="fig-label">Figure 1. U.S. Paperboard vs. Plastic Packaging Landfilled per $1B Constant-2015 USD GDP (1960-2018)</div>
  {{ svgs.fig1_macro_split }}
  <figcaption>Source: Author calculations merging U.S. EPA SMM Containers &amp; Packaging tables (1960-2018) with World Bank real GDP (constant 2015 USD) on a proportional time axis. Post-1980 paperboard landfilling fell -87.7% per unit GDP while packaging plastics rose +9.2%.</figcaption>
</figure>

<p>Table 2 pairs two-point log-arc elasticities alongside log-linear OLS slopes for both 1980-2018 (n = 8, df = 6) and 2000-2018 (n = 6 EPA snapshot years: 2000, 2005, 2010, 2015, 2017, and 2018; df = 4, unevenly spaced). Between 2000 and 2018, total C&amp;P achieved strong relative decoupling in generation (&epsilon;<sub>gen</sub> = {{ "%.3f"|format(w00.total_cp.e_gen_gdp) }}) and absolute decoupling in landfilling (&epsilon;<sub>lf</sub> = {{ "%.3f"|format(w00.total_cp.e_lf_gdp) }}; OLS &beta; = {{ "%.3f"|format(w00.total_cp.e_lf_gdp_ols) }}, SE = {{ "%.3f"|format(w00.total_cp.e_lf_gdp_ols_se) }}). Paperboard (&epsilon;<sub>lf</sub> = {{ "%.3f"|format(w00.paper_paperboard.e_lf_gdp) }}; OLS {{ "%.3f"|format(w00.paper_paperboard.e_lf_gdp_ols) }}), steel ({{ "%.3f"|format(w00.steel.e_lf_gdp) }}; OLS {{ "%.3f"|format(w00.steel.e_lf_gdp_ols) }}), and glass ({{ "%.3f"|format(w00.glass.e_lf_gdp) }}; OLS {{ "%.3f"|format(w00.glass.e_lf_gdp_ols) }}) all decoupled negatively, confirming their 1980-2018 OLS slopes. Three streams posted positive 2000-2018 landfill arc elasticities: plastic packaging (+{{ "%.3f"|format(w00.plastic.e_lf_gdp) }}; OLS +{{ "%.3f"|format(w00.plastic.e_lf_gdp_ols) }}, SE = {{ "%.3f"|format(w00.plastic.e_lf_gdp_ols_se) }}, R<sup>2</sup> = {{ "%.2f"|format(w00.plastic.e_lf_gdp_ols_r2) }}; 1980-2018 OLS +{{ "%.3f"|format(w80.plastic.e_lf_gdp_ols) }}), wood industrial pallets (+{{ "%.3f"|format(w00.wood.e_lf_gdp) }}; OLS +{{ "%.3f"|format(w00.wood.e_lf_gdp_ols) }}), and aluminum (+{{ "%.3f"|format(w00.aluminum.e_lf_gdp) }} arc, though its 2000-2018 OLS slope +{{ "%.3f"|format(w00.aluminum.e_lf_gdp_ols) }}, SE = {{ "%.3f"|format(w00.aluminum.e_lf_gdp_ols_se) }}, R<sup>2</sup> = {{ "%.2f"|format(w00.aluminum.e_lf_gdp_ols_r2) }}, is statistically indistinguishable from zero). Among large curbside consumer substrates (10.09M st landfilled), plastic packaging stands alone in sustained, statistically tight landfill coupling.</p>

<p>Two historical boundaries qualify Table 2. First, federal EPA SMM packaging accounts end in 2018 (U.S. EPA, 2020), eight years prior to this study, omitting post-2019 e-commerce packaging growth and MRF sorting retooling. Second, while Our World in Data trade-adjusted emissions show U.S. net-import CO<sub>2</sub> rising only from {{ "%.2f"|format(oc_1990.trade_co2_share_pct) }}% ({{ oc_1990.year }}) to +{{ "%.2f"|format(oc_latest.trade_co2_share_pct) }}% ({{ oc_latest.year }}), aggregate carbon trade shares do not capture physical scrap exports: prior to China's 2018 National Sword import ban, U.S. curbside recovery relied heavily on exporting baled paper and mixed plastics to Asian reprocessors (Brooks, Wang, and Jambeck, 2018). Post-2018 domestic MRF strains reflect both substrate economics and that structural loss of export outlets.</p>

<div class="table-wrap">
  <div class="table-caption">Table 2. U.S. Containers &amp; Packaging Mass Flows, Log-Arc Elasticities, and Log-Linear OLS Slopes (1960-2018)</div>
  <table>
    <thead>
      <tr>
        <th>EPA C&amp;P Material Category</th>
        <th class="num">2018 Gen</th>
        <th class="num">Recyc %</th>
        <th class="num">2018 LF</th>
        <th class="num">&epsilon;<sub>gen</sub><br/>00-18</th>
        <th class="num">&epsilon;<sub>lf</sub><br/>80-18</th>
        <th class="num">&beta;<sub>lf</sub><sup>OLS</sup> (SE)<br/>80-18 (n=8)</th>
        <th class="num">&epsilon;<sub>lf</sub><br/>00-18</th>
        <th class="num">&beta;<sub>lf</sub><sup>OLS</sup> (SE)<br/>00-18 (n=6)</th>
        <th class="num">R<sup>2</sup><br/>00-18</th>
        <th class="num">&epsilon;<sub>cons</sub><br/>00-18</th>
      </tr>
    </thead>
    <tbody>
      {% for r in elasticity_rows %}
      <tr{% if r.key in ('total_cp', 'paper_paperboard', 'plastic') %} class="emph"{% endif %}>
        <td>{{ r.label }}</td>
        <td class="num">{{ "{:,}".format(r.gen_2018_kt) }}</td>
        <td class="num">{{ "%.1f"|format(r.rec_rate_2018) }}%</td>
        <td class="num">{{ "{:,}".format(r.lf_2018_kt) }}</td>
        <td class="num">{{ "%+.3f"|format(r.e00_gen) }}</td>
        <td class="num">{{ "%+.3f"|format(r.e80_lf) }}</td>
        <td class="num" style="white-space:nowrap">{{ "%+.3f"|format(r.e80_lf_ols) }} ({{ "%.3f"|format(r.e80_lf_ols_se) }})</td>
        <td class="num {% if r.e00_lf > 0 %}amber{% else %}teal{% endif %}">{{ "%+.3f"|format(r.e00_lf) }}</td>
        <td class="num {% if r.e00_lf_ols > 0 %}amber{% else %}teal{% endif %}" style="white-space:nowrap">{{ "%+.3f"|format(r.e00_lf_ols) }} ({{ "%.3f"|format(r.e00_lf_ols_se) }})</td>
        <td class="num">{{ "%.2f"|format(r.e00_lf_ols_r2) }}</td>
        <td class="num">{{ "%+.3f"|format(r.e00_cons) }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: Tonnages in thousand U.S. short tons (U.S. EPA, 2020 C&amp;P only; excludes non-packaging plastics). OLS checks fit ln(LF_t) = alpha + beta*ln(GDP_t) across EPA snapshot years: n = 8 (1980, 1990, 2000, 2005, 2010, 2015, 2017, 2018; df = 6) and n = 6 (2000-2018; df = 4), noting uneven interval spacing and small-sample degrees of freedom; R<sup>2</sup> (00-18) reports the 2000-2018 OLS goodness of fit. Full 1960-2018 (n = 10, df = 8) OLS landfill slopes confirm the split: plastic +{{ "%.3f"|format(elasticity_rows[2].e60_lf_ols) }} vs. paperboard {{ "%.3f"|format(elasticity_rows[1].e60_lf_ols) }}.</div>
</div>

<h2>4. Voluntary Corporate Pledges, Sector Deflators, and 10-K Volume Identification (2018-2025)</h2>
<p>Between 2018 and 2025, major consumer brands pledged voluntary virgin plastic reductions under the Ellen MacArthur Foundation (EMF) Global Commitment. Evaluating headline progress requires separating merger artifacts, inflation illusion across heterogeneous product categories, and foreign-currency translation or structural bottler shifts.</p>

<p>First, among all {{ all_sig.company_count }} EMF signatories reporting continuous weight and Post-Consumer Recycled (PCR) shares from 2018 to 2025 (EMF, 2026), aggregate plastic mass rose +{{ "%.2f"|format(all_sig.weight_chg_pct) }}% ({{ "%.2f"|format(all_sig.weight_2018_mt / 1e6) }}M to {{ "%.2f"|format(all_sig.weight_2025_mt / 1e6) }}M metric tonnes) and virgin resin increased +{{ "%.2f"|format(all_sig.virgin_chg_pct) }}%. Removing packaging converters leaves {{ brands_only.company_count }} consistent brands and retailers: Amcor's consolidation with Berry Global inflated converter totals inside the pooled EMF ledger. Across those {{ brands_only.company_count }} brands, total plastic weight held flat at {{ "%.2f"|format(brands_only.weight_chg_pct) }}% ({{ "%.2f"|format(brands_only.weight_2018_mt / 1e6) }}M to {{ "%.2f"|format(brands_only.weight_2025_mt / 1e6) }}M MT), while weighted PCR jumped from {{ "%.2f"|format(brands_only.weighted_pcr_2018_pct) }}% to {{ "%.2f"|format(brands_only.weighted_pcr_2025_pct) }}%, yielding a -{{ "%.1f"|format(brands_only.virgin_chg_pct|abs) }}% net virgin reduction led by European-headquartered firms (Unilever -36.0%, Nestle -28.0%, Henkel -45.7%) and PepsiCo (-26.3%) rather than volume cuts at Coca-Cola (+0.8% virgin).</p>

<p>Second, corporate disclosures routinely normalize packaging tonnage against nominal sales revenue ("kg per $1,000 sales"). During 2021-2024 inflation, consumer prices climbed 15% to 34% across categories without an offsetting contraction in unit shipments. Figure 2 and Table 3 apply Equation (2) across all {{ panel_count }} U.S. SEC-listed CPGs and retailers with multi-year matched EMF tonnage and 10-K revenues (U.S. SEC, 2026; Coty Inc. matched only 2025 cross-sectionally at 15,766 MT / $5.89B sales and is excluded from longitudinal panels). Nominally, all {{ panel_count }} firms report headline intensity declines (-9.8% to -37.6%). Deflating by uniform U.S. CPI-U flips {{ flipped_cpiu_count }} of {{ panel_count }} firms (Coca-Cola, Starbucks, McCormick, and Target) to positive real intensity growth. Replacing uniform Grocery CPI with sector-matched BLS CPI indices (BLS, 2026) refines this test cleanly: because general-merchandise Core Goods inflation (+{{ "%.1f"|format(panel_by_ticker.TGT.sector_cpi_window_chg_pct) }}%) trailed Grocery CPI (+{{ "%.1f"|format(panel_by_ticker.TGT.food_cpi_window_chg_pct) }}%), Target reverts to a -{{ "%.1f"|format(panel_by_ticker.TGT.real_sector_kg_per_1k_chg_pct|abs) }}% real reduction, and Colgate's improvement deepens to {{ "%+.1f"|format(panel_by_ticker.CL.real_sector_kg_per_1k_chg_pct) }}% under Personal Care CPI (+{{ "%.1f"|format(panel_by_ticker.CL.sector_cpi_window_chg_pct) }}%). Three branded firms remain sign-flipped under both CPI-U and sector-matched deflators ({{ flipped_sector_tickers }}): for instance, McCormick's +{{ "%.2f"|format(panel_by_ticker.MKC.plastic_wt_chg_pct) }}% physical plastic growth against {{ "%+.2f"|format(panel_by_ticker.MKC.real_cpiu_rev_chg_pct) }}% real CPI-U sales yields a {{ "%+.2f"|format(panel_by_ticker.MKC.real_cpiu_kg_per_1k_chg_pct) }}% real CPI-U intensity increase, and {{ "%+.2f"|format(panel_by_ticker.MKC.real_sector_kg_per_1k_chg_pct) }}% under Food-at-Home CPI (where real revenue fell {{ "%.2f"|format(panel_by_ticker.MKC.real_sector_rev_chg_pct) }}%).</p>

<p>Third, applying U.S. price deflators to global consolidated USD revenues introduces FX translation bias when the dollar appreciates: Federal Reserve Board (2026) Nominal Broad USD Index (DTWEXBGS) rose +6.04% from 115.73 (2019) to 122.72 (2025), while non-U.S. revenues reached 75.8% at Mondelez and 60.1% at Coca-Cola. To eliminate FX and U.S. CPI-mix confounding, Table 3 adds an FX-free Form 10-K MD&amp;A organic volume/traffic intensity check across all {{ mda_reported_count }} consolidated reporters. All {{ mda_agree_count }} of {{ mda_reported_count }} firms agree in sign with sector-matched CPI deflation: PepsiCo (-{{ "%.1f"|format(panel_by_ticker.PEP.mda_org_vol_intensity_chg_pct|abs) }}%), Colgate ({{ "%.1f"|format(panel_by_ticker.CL.mda_org_vol_intensity_chg_pct) }}%), Mondelez ({{ "%.1f"|format(panel_by_ticker.MDLZ.mda_org_vol_intensity_chg_pct) }}% organic; -{{ "%.1f"|format(panel_by_ticker.MDLZ.mda_tot_vol_intensity_chg_pct|abs) }}% incl. M&amp;A), Keurig Dr Pepper ({{ "%.1f"|format(panel_by_ticker.KDP.mda_org_vol_intensity_chg_pct) }}%), and Target ({{ "%.1f"|format(panel_by_ticker.TGT.mda_org_vol_intensity_chg_pct) }}% per transaction on +{{ "%.1f"|format(panel_by_ticker.TGT.mda_cum_org_vol_pct) }}% cumulative traffic) cut packaging per physical unit, while McCormick rises +{{ "%.1f"|format(panel_by_ticker.MKC.mda_org_vol_intensity_chg_pct) }}% organically (+{{ "%.1f"|format(panel_by_ticker.MKC.mda_tot_vol_intensity_chg_pct) }}% incl. M&amp;A). On Coca-Cola, two Form 10-K mechanisms explain why its +{{ "%.2f"|format(ko_phys_per_case_chg_pct) }}% physical unit-case intensity (+{{ "%.2f"|format(ko_unit_case_chg_pct) }}% cases from 30.3B to 33.8B vs. +{{ "%.2f"|format(ko_row.plastic_wt_chg_pct) }}% plastic; +{{ "%.1f"|format(ko_row.mda_org_vol_intensity_chg_pct) }}% on concentrate volume) sits 12.6 pp below its +{{ "%.1f"|format(ko_row.real_sector_kg_per_1k_chg_pct) }}% Food-CPI revenue intensity: (1) cumulative {{ "%.1f"|format(ko_row.mda_cum_fx_pct) }}% emerging-market FX headwinds across FY2020-FY2025 Form 10-Ks, and (2) bottler refranchising structural divestitures (-4.0% net 2023-2025 sales drag in Philippines, Bangladesh, and India), which shifted consolidated sales toward concentrate pricing while EMF tracks finished system packaging tonnage.</p>

<figure>
  <div class="fig-label">Figure 2. Nominal vs. Sector-Matched BLS CPI Deflated Packaging Intensity Across 9 U.S. Public CPGs</div>
  {{ svgs.fig2_cpg_cpi_decoupling }}
  <figcaption>Source: Author calculations merging SEC EDGAR 10-K revenues, EMF 2026 plastic weight, and matched U.S. BLS CPI series (Food at Home CUUR0000SAF11, Food Away From Home CUUR0000SEFV, Personal Care CUUR0000SEGB, Core Goods CUUR0000SACL1E, CPI-U CUUR0000SA0). Asterisks (*) denote the 3 brands robustly sign-flipped under sector-matched CPI.</figcaption>
</figure>

<div class="table-wrap">
  <div class="table-caption">Table 3. Nominal, CPI-U, Sector-Matched, and 10-K Volume Packaging Intensity &amp; Statutory EPR Rates</div>
  <table>
    <thead>
      <tr>
        <th>Ticker</th>
        <th>Window</th>
        <th>Matched BLS Index</th>
        <th class="num">Plast Wt</th>
        <th class="num">Nom. Rev</th>
        <th class="num">Nom. kg/$1k</th>
        <th class="num">CPI-U</th>
        <th class="num">Sect. CPI</th>
        <th class="num">10-K Vol</th>
        <th class="num">Virgin t/$1M EBIT</th>
        <th class="num">CA $/lb</th>
        <th class="num">CO $/lb</th>
      </tr>
    </thead>
    <tbody>
      {% for r in panel %}
      <tr{% if r.decoupling_sign_flipped_by_sector_cpi %} class="emph"{% endif %}>
        <td>{{ r.ticker }}</td>
        <td style="white-space:nowrap">{{ r.start_year }}-{{ (r.end_year|string)[2:] }}</td>
        <td>{{ r.sector_cpi_label }}</td>
        <td class="num">{{ "%+.1f"|format(r.plastic_wt_chg_pct) }}%</td>
        <td class="num">{{ "%+.1f"|format(r.nominal_rev_chg_pct) }}%</td>
        <td class="num">{{ "%+.1f"|format(r.nominal_kg_per_1k_chg_pct) }}%</td>
        <td class="num {% if r.real_cpiu_kg_per_1k_chg_pct > 0 %}amber{% else %}teal{% endif %}">{{ "%+.1f"|format(r.real_cpiu_kg_per_1k_chg_pct) }}%</td>
        <td class="num {% if r.real_sector_kg_per_1k_chg_pct > 0 %}amber{% else %}teal{% endif %}">{{ "%+.1f"|format(r.real_sector_kg_per_1k_chg_pct) }}%{% if r.decoupling_sign_flipped_by_sector_cpi %}*{% endif %}</td>
        <td class="num {% if (r.mda_unit_case_intensity_chg_pct if r.mda_unit_case_intensity_chg_pct is not none else (r.mda_org_vol_intensity_chg_pct or 0)) > 0 %}amber{% elif r.mda_org_vol_intensity_chg_pct is not none %}teal{% endif %}">
          {% if r.mda_unit_case_intensity_chg_pct is not none %}
            {{ "%+.1f"|format(r.mda_unit_case_intensity_chg_pct) }}%*
          {% elif r.mda_org_vol_intensity_chg_pct is not none %}
            {{ "%+.1f"|format(r.mda_org_vol_intensity_chg_pct) }}%{% if r.mda_org_vol_intensity_chg_pct > 0 %}*{% endif %}
          {% else %}
            n/r
          {% endif %}
        </td>
        <td class="num">{{ "%.1f"|format(r.latest_virgin_t_per_1m_op_inc) if r.latest_virgin_t_per_1m_op_inc is not none else "-" }}</td>
        <td class="num">${{ "%.2f"|format(r.ca_2027_rate_per_lb) }}</td>
        <td class="num">${{ "%.2f"|format(r.co_2027_rate_per_lb) }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: Excludes single-year match Coty (COTY). 10-K Vol compounds Form 10-K MD&amp;A organic volume/mix or traffic (KO unit cases +11.6%, MKC +8.4% incl. M&amp;A, MDLZ {{ "%+.1f"|format(panel_by_ticker.MDLZ.mda_tot_vol_intensity_chg_pct) }}% incl. M&amp;A); all 7/7 reporting firms match Sector CPI signs. SBUX (+31.1% store growth) and WMT are marked n/r for lack of consolidated numeric unit-volume bridges. * Sign-flipped positive.</div>
</div>

<h2>5. Capital-Adjusted Value-Chain Profitability and MRF Spot-Price Exposure</h2>
<p>GAAP operating margin (EBIT/Revenue) alone overstates economic rents in capital-intensive landfill networks relative to asset-light brands and high-turnover retailers, while acquisition goodwill distorts balance-sheet book capital after M&amp;A waves. Figure 3 (Panel A) and Table 4 expand FY2025 SEC EDGAR XBRL accounts across all 26 filers to compare EBIT margin, EBITDA margin, CapEx intensity, Goodwill and Intangibles (% Assets), Return on Invested Capital (ROIC), Tangible ROIC (ROTIC = NOPAT / [Invested Capital - Goodwill - Intangibles]), EBIT/Net PP&amp;E, and EBIT/Assets across five separated tiers.</p>

<p>Two structural patterns hold even after stripping acquisition accounting. First, Big-3 waste and landfill giants (WM, Republic Services, Waste Connections; combined revenue ${{ "%.2f"|format(big3_m.revenue_usd_b) }}B) earn the highest EBIT ({{ "%.2f"|format(big3_m.median_op_margin_pct) }}%) and EBITDA ({{ "%.2f"|format(big3_m.median_ebitda_margin_pct) }}%) margins alongside {{ "%.2f"|format(big3_m.median_capex_pct_rev) }}% CapEx intensity and {{ "%.1f"|format(big3_m.median_gw_intangibles_pct_assets) }}% median Goodwill plus Intangibles share of assets. On unadjusted book capital, Big-3 {{ "%.2f"|format(big3_m.median_roic_pct) }}% ROIC sits below asset-light Branded CPGs ({{ "%.2f"|format(brand_m.median_roic_pct) }}%) and Retailers ({{ "%.2f"|format(retail_m.median_roic_pct) }}%), yet +{{ "%.1f"|format(roic_big3_vs_conv_pct) }}% above the {{ conv_m.company_count }} Packaging Converters ({{ "%.2f"|format(conv_m.median_roic_pct) }}% ROIC, {{ "%.2f"|format(conv_m.median_ebitda_margin_pct) }}% EBITDA, ${{ "%.2f"|format(conv_m.revenue_usd_b) }}B revenue). Stripping Goodwill and Intangibles <em>widens</em> Big-3 landfills' advantage over converters to +{{ "%.1f"|format(rotic_big3_vs_conv_pct) }}% on Tangible ROIC ({{ "%.2f"|format(big3_m.median_rotic_pct) }}% vs. {{ "%.2f"|format(conv_m.median_rotic_pct) }}%), because historical waste consolidation left Big-3 with {{ "%.1f"|format(big3_m.median_gw_intangibles_pct_assets) }}% median goodwill and intangibles (even above converters' {{ "%.1f"|format(conv_m.median_gw_intangibles_pct_assets) }}% cohort median, despite M&amp;A-heavy outliers like Amcor at 50.4% and Sonoco at 46.5%), placing Big-3 landfills above Retailers ({{ "%.2f"|format(retail_m.median_rotic_pct) }}% ROTIC) and higher on EBIT/Net PP&amp;E ({{ "%.2f"|format(big3_m.median_ebit_net_ppe_pct) }}% vs. {{ "%.2f"|format(conv_m.median_ebit_net_ppe_pct) }}%; pre-tax EBITA/Tangible IC {{ "%.2f"|format(big3_m.median_ebita_tangible_ic_pct) }}% vs. {{ "%.2f"|format(conv_m.median_ebita_tangible_ic_pct) }}%). Branded CPGs remain in a separate asset-light regime: 3 of 8 firms (Mondelez, Keurig Dr Pepper, Coty) have negative tangible capital from acquired brand trademarks, while the 5 positive-TIC firms post {{ "%.2f"|format(brand_m.median_rotic_pct) }}% ROTIC and {{ "%.2f"|format(brand_m.median_ebit_net_ppe_pct) }}% cohort EBIT/PP&amp;E. Second, Northeast MRF-exposed roll-up Casella Waste Systems (CWST, n = 1) shows {{ "%.2f"|format(cwst_m.median_op_margin_pct) }}% EBIT ({{ "%.2f"|format(cwst_m.median_roic_pct) }}% ROIC) partly from roll-up D&amp;A ({{ "%.2f"|format(cwst_m.median_da_pct_rev) }}% of revenue vs. {{ "%.2f"|format(big3_m.median_da_pct_rev) }}% Big-3), yet still earns only {{ "%.2f"|format(cwst_m.median_rotic_pct) }}% ROTIC ({{ "%.2f"|format(cwst_m.median_ebita_tangible_ic_pct) }}% EBITA/TangIC; {{ "%.2f"|format(cwst_m.median_ebit_net_ppe_pct) }}% EBIT/PP&amp;E) and trails Big-3 cash EBITDA by over 10 pp.</p>

<div class="table-wrap">
  <div class="table-caption">Table 4. FY2025 Capital-Adjusted &amp; Tangible Value-Chain Profitability Across 26 SEC Filers</div>
  <table>
    <thead>
      <tr>
        <th style="width:27%">Value-Chain Tier (SEC 10-K/20-F)</th>
        <th class="num">n</th>
        <th class="num">Rev ($B)</th>
        <th class="num">EBIT %</th>
        <th class="num">EBITDA %</th>
        <th class="num">CapEx %</th>
        <th class="num">GW+Int%A</th>
        <th class="num">ROIC %</th>
        <th class="num">ROTIC %</th>
        <th class="num">EBIT/PPE</th>
        <th class="num">EBIT/Ast</th>
      </tr>
    </thead>
    <tbody>
      {% for m in margins %}
      <tr{% if 'Landfill' in m.layer or 'Converters' in m.layer %} class="emph"{% endif %}>
        <td>{{ m.layer }}</td>
        <td class="num">{{ m.company_count }}</td>
        <td class="num">${{ "%.1f"|format(m.revenue_usd_b) }}</td>
        <td class="num">{{ "%.2f"|format(m.median_op_margin_pct) }}%</td>
        <td class="num">{{ "%.2f"|format(m.median_ebitda_margin_pct) }}%</td>
        <td class="num">{{ "%.2f"|format(m.median_capex_pct_rev) }}%</td>
        <td class="num">{{ "%.1f"|format(m.median_gw_intangibles_pct_assets) }}%</td>
        <td class="num {% if (m.median_roic_pct or 0) < 5 %}amber{% else %}teal{% endif %}">{{ "%.2f"|format(m.median_roic_pct) }}%</td>
        <td class="num {% if (m.median_rotic_pct or 0) < 10 %}amber{% else %}teal{% endif %}">{{ "%.2f"|format(m.median_rotic_pct) }}%{% if m.rotic_valid_count < m.company_count %}<sup>a</sup>{% endif %}</td>
        <td class="num">{{ "%.1f"|format(m.median_ebit_net_ppe_pct) }}%</td>
        <td class="num">{{ "%.2f"|format(m.median_roa_ebit_pct) }}%</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: FY2025 medians from SEC XBRL CompanyFacts. NOPAT uses effective tax clamped to [0%, 35%]; Invested Capital = Debt + Equity - Cash; Tangible IC = IC - Goodwill - Intangibles (ex GW). <sup>a</sup> Excludes 3 Branded CPGs with negative Tangible IC due to brand intangibles (MDLZ, KDP, COTY; valid n = 5/8).</div>
</div>

<p>Downstream tipping-fee and MRF bale records explain why converters under-earn and why collection systems stall. EREF (2024) national average MSW landfill gate rates rose {{ "%.1f"|format(muni.eref_tip_fee_nominal_chg_2018_2024_pct) }}% nominally from ${{ "%.2f"|format(eref_18) }} (2018) to ${{ "%.2f"|format(eref_24) }}/short ton (2024), a {{ "%.1f"|format(muni.eref_tip_fee_real_cpiu_chg_2018_2024_pct) }}% real CPI-U decline ($84.44/t in the Northeast). Meanwhile, across {{ mrf_corr.quarter_count }} reported NERC quarters (2020-2025, omitting missing 2023 quarters), MRF net commodity resale revenue (NERC, 2020-2025) covaries tightly with spot BLS Wastepaper PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_wastepaper_wpu0912) }}) and Plastic Resins PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_plastic_resin_wpu066) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_plastic_resin_wpu066) }}), while showing zero link to downstream corrugated box prices (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_corrugated_wpu091503) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_corrugated_wpu091503) }}). Excluding the 6-quarter 2022-Q3-to-2024-Q1 gap leaves n = {{ mrf_corr.diff_pair_count_ex_2023_gap }} within-period differences; because earlier 2020-2022 and 2024 NERC releases stepped in 2-to-4-quarter intervals, only n = {{ mrf_corr.diff_pair_count_strictly_adjacent }} pairs are strictly adjacent 1-quarter steps. Correlations hold across unscaled n = {{ mrf_corr.diff_pair_count_ex_2023_gap }} differences (Wastepaper r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_diff_mrf_net_vs_wastepaper_wpu0912) }}; Plastic Resin r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_plastic_resin_wpu066) }}, {{ fmt_pval(mrf_corr.p_diff_mrf_net_vs_plastic_resin_wpu066) }}), strengthen when normalized per quarter (dX/dq, n = {{ mrf_corr.diff_pair_count_ex_2023_gap }}: Wastepaper r = {{ "%.4f"|format(mrf_corr.r_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}; Resin r = {{ "%.4f"|format(mrf_corr.r_diff_norm_mrf_net_vs_plastic_resin_wpu066) }}, {{ fmt_pval(mrf_corr.p_diff_norm_mrf_net_vs_plastic_resin_wpu066) }}), and match strictly adjacent 1-quarter pairs (n = {{ mrf_corr.diff_pair_count_strictly_adjacent }}, OCC r = {{ "%.4f"|format(mrf_corr.r_diff_adj_mrf_net_vs_wastepaper_wpu0912) }}, p = {{ "%.4f"|format(mrf_corr.p_diff_adj_mrf_net_vs_wastepaper_wpu0912) }}). From its 2021-Q3 peak (${{ "%.2f"|format(mrf_peak.with_residuals_usd_per_ton) }}/t), MRF net revenue fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/t in {{ mrf_latest.quarter }} as contamination consumed {{ "%.1f"|format(mrf_latest.contamination_tax_pct) }}% of gross value, opening a -${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton - mrf_latest.with_residuals_usd_per_ton) }}/t shortfall against NERC's Q2 2024 ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/t cost benchmark (holding that sorting benchmark flat across 2020-2025 abstracts from regional labor and energy cost inflation, making late-2025 real deficits conservative).</p>

<figure>
  <div class="fig-label">Figure 3. Capital-Adjusted FY2025 Profitability (EBIT Margin vs. ROIC) and NERC MRF Bale Deficit</div>
  {{ svgs.fig3_margins_and_mrf }}
  <figcaption>Source: Author calculations from 26 SEC EDGAR 10-K/20-F filings (Panel A) and NERC Blended MRF Commodity Value Reports across 12 published quarters, 2020-Q1 through 2025-Q4 with 2023 omitted (Panel B).</figcaption>
</figure>

<h2>6. Climate Externalities, Entity Boundaries, and Counterfactual Trade-Offs</h2>
<p>Quantifying packaging climate damages requires enforcing gas differentiation, EPA-standard GDP-deflator indexing, and strict entity-boundary matching (U.S. EPA, 2023a, 2024). Pricing EPA GHGRP landfill methane (AR4 CO<sub>2</sub>e) at SC-CO<sub>2</sub> overstates true gas-specific climate damages by {{ "%.2f"|format(lf.naive_overstatement_multiple) }}x (${{ "%.2f"|format(lf.naive_gwp100_co2e_externality_usd_b) }}B vs. ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B under 2025-USD SC-CH<sub>4</sub>). Separating firm-owned industrial plants from sector aggregates across {{ up.active_facility_count }} active GHGRP sites ({{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT fossil CO<sub>2</sub>e, ${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B at 2.0%) shows exactly {{ up.matched_converter_facility_count }} facilities belong to the {{ sec_conv_count }} SEC converters ({{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT, ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B or {{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of converter EBIT), while {{ up.resin_plant_count }} independent chemical resin plants emit {{ "%.2f"|format(up.resin_plants_fossil_mmt) }} MMT ({{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x downstream plastic packaging plants' {{ "%.2f"|format(up.plastic_pkg_mfg_fossil_mmt) }} MMT).</p>

<div class="table-wrap">
  <div class="table-caption">Table 5. Entity-Matched Unpriced Climate Externalities and Material Losses (2025 USD via GDP Deflator)</div>
  <table>
    <thead>
      <tr>
        <th style="width:29%">System Layer &amp; Entity Boundary</th>
        <th style="width:27%">Physical Burden (Verified Scope)</th>
        <th class="num" style="width:11%">2.5% Rate</th>
        <th class="num" style="width:11%">2.0% Central</th>
        <th class="num" style="width:11%">1.5% Rate</th>
        <th style="width:11%">Matched EBIT</th>
      </tr>
    </thead>
    <tbody>
      <tr class="emph">
        <td><strong>Matched Converter Plants</strong> ({{ up.matched_converter_facility_count }} sites)</td>
        <td>{{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT Scope 1 fossil CO2e</td>
        <td class="num">${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['2.5%'].usd_2025 / 1000.0) }}B</td>
        <td class="num amber">${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B</td>
        <td class="num">${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['1.5%'].usd_2025 / 1000.0) }}B</td>
        <td>${{ "%.2f"|format(up.converter_op_income_usd_b) }}B ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}%)</td>
      </tr>
      <tr>
        <td>All Active U.S. Chain Plants ({{ up.active_facility_count }} sites; incl. {{ up.resin_plant_count }} resin)</td>
        <td>{{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT Scope 1 CO2e (excl. 71 zero sites)</td>
        <td class="num">${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['2.5%']) }}B</td>
        <td class="num amber">${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B</td>
        <td class="num">${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['1.5%']) }}B</td>
        <td>Industry scope</td>
      </tr>
      <tr>
        <td>U.S. Municipal Landfills (1,333 sites, Subpart HH)</td>
        <td>{{ "%.3f"|format(lf.physical_ch4_mmt) }} MMT phys. CH4 + {{ "%.2f"|format(lf.fossil_co2_mmt) }} MMT CO2</td>
        <td class="num">${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['2.5%']) }}B</td>
        <td class="num amber">${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B</td>
        <td class="num">${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['1.5%']) }}B</td>
        <td>Big-3: ${{ "%.2f"|format(lf.big3_waste_op_income_usd_b) }}B</td>
      </tr>
      <tr>
        <td>NREL All Post-Consumer Plastics ({{ "{:,}".format(muni.nrel_landfilled_metric_kt) }} kt MT / {{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }}M st)</td>
        <td>All sectors (packaging + non-pkg); ${{ "%.1f"|format(muni.nrel_lost_plastic_value_2019_usd_b) }}B scrap (2019) / ${{ "%.2f"|format(muni.municipal_plastic_tipping_2024_usd_b) }}B gate (2024)</td>
        <td class="num">-</td>
        <td class="num">-</td>
        <td class="num">-</td>
        <td>10 CPGs: ${{ "%.1f"|format(muni.cpg_op_income_usd_b) }}B</td>
      </tr>
    </tbody>
  </table>
  <div class="table-note">Notes: Primary 2025-USD SC-GHG uses World Bank/BEA GDP Deflator (1.2236x): SC-CO2 = ${{ "%.1f"|format(sc_co2_rates['2.5%'].usd_2025) }} (2.5%), ${{ "%.1f"|format(sc_co2_rates['2.0%'].usd_2025) }} (2.0%), ${{ "%.1f"|format(sc_co2_rates['1.5%'].usd_2025) }} (1.5%); SC-CH4 = ${{ "%.1f"|format(sc_ch4_rates['2.5%'].usd_2025) }}, ${{ "%.1f"|format(sc_ch4_rates['2.0%'].usd_2025) }}, ${{ "%.1f"|format(sc_ch4_rates['1.5%'].usd_2025) }}/MT. CPI-U sensitivity (+1.66%) yields ${{ "%.2f"|format(up.climate_externality_2025_cpiu_usd_b) }}B (all plants) and ${{ "%.2f"|format(lf.gas_specific_externality_2025_cpiu_usd_b) }}B (landfills).</div>
</div>

<h3>6.1 Curbside Landfill Carbon Leverage</h3>
<p>WARM v16 underscores two abatement asymmetries (Figure 4). First, fossil plastics sit essentially inert inside landfills (0.02 MTCO<sub>2</sub>e/short ton across PET, HDPE, LDPE, PP, and PS); the {{ "%.2f"|format(lf.physical_ch4_mmt) }} MMT of landfill methane derives overwhelmingly from decomposing food waste and paper. Second, mass-only diversion goals misallocate recovery effort across curbside materials: across the five curbside-modeled EPA C&amp;P streams ({{ "%.1f"|format(pig.modeled_curbside_share_of_total_cp_pct) }}% of 30,470 kt total C&amp;P), aluminum represents {{ "%.1f"|format(pig.stream_carbon_leverage[0].modeled_curbside_mass_share_pct) }}% of landfilled mass (1,000 kt) yet {{ "%.1f"|format(pig.stream_carbon_leverage[0].carbon_opp_share_pct) }}% of uncaptured WARM v16 carbon savings ({{ "%.2f"|format(pig.stream_carbon_leverage[0].carbon_to_mass_leverage) }}x leverage; {{ "%.2f"|format(pig.stream_carbon_leverage[0].uncaptured_mmtco2e_per_yr) }} MMTCO<sub>2</sub>e/yr vs. {{ "%.2f"|format(pig.stream_carbon_leverage[3].uncaptured_mmtco2e_per_yr) }} MMTCO<sub>2</sub>e/yr across 10.09M st of landfilled packaging plastics at {{ "%.2f"|format(pig.stream_carbon_leverage[3].carbon_to_mass_leverage) }}x).</p>

<figure>
  <div class="fig-label">Figure 4. Share of Curbside Landfill Mass vs. Share of Missed WARM v16 Recycling Carbon Savings</div>
  {{ svgs.fig4_carbon_leverage }}
  <figcaption>Source: Author calculations merging 2018 EPA SMM landfilled C&amp;P tonnage (five curbside-modeled streams totaling 23,420 kt, or 76.9% of 30,470 kt C&amp;P) with EPA WARM v16 recycling-minus-landfill GHG factors.</figcaption>
</figure>

<h3>6.2 Scope 2 Boundaries and the Food-Waste Barrier Counterfactual</h3>
<p>Two LCA qualifications prevent over-interpreting Table 5 and Figure 4. First, EPA GHGRP covers Scope 1 direct fuel-combustion and process emissions only. Petrochemical ethylene cracking and resin polymerization are direct-combustion intensive (Scope 1), whereas downstream plastic thermoforming, blow molding, and film extrusion rely primarily on purchased grid electricity (Scope 2). Consequently, the {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x resin-to-converter GHGRP emission ratio overstates full cradle-to-gate asymmetry unless Scope 2 electricity loads are audited alongside Scope 1 inventories. Second, substituting away from high-barrier multi-layer polymer films toward permeable uncoated paperboard or heavier glass containers carries a critical food-waste counterfactual: as Heller, Selke, and Keoleian (2019) show across product-level LCAs, even minor increases in perishable food spoilage generate downstream methane emissions in municipal landfills that can exceed the upstream manufacturing carbon saved by eliminating plastic film. Packaging material switches are therefore net climate-positive primarily where moisture/oxygen barrier demands are moderate (secondary transit shippers, beverages, dry goods, rigid tubs) rather than universally across fresh-protein barrier films.</p>

<h2>7. Statutory Policy Mechanisms: 2027 CAA EPR Schedules vs. Deposit Return Systems</h2>
<p>Across the 10 U.S. bottle bill states ({{ "%.2f"|format(pol_dep.bottle_bill_population_millions) }}M residents, {{ "%.1f"|format(pol_dep.bottle_bill_us_pop_share_pct) }}% of the U.S. population), Container Recycling Institute audits (CRI, 2025) record a {{ "%.0f"|format(pol_dep.on_deposit_avg_pct) }}% average beverage container recycling rate versus {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% without deposits ({{ "%.2f"|format(pol_dep.capture_multiple) }}x), directly closing the {{ "%.0f"|format(trp.lost_at_household_pct) }}% household bin-loss gap documented by The Recycling Partnership (2024) (Figure 5). Deposit denomination strongly governs capture: 5-cent states average {{ "%.1f"|format(pol_dep.five_cent_states_avg_2025_pct) }}%, whereas 10-cent states average {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% excluding Connecticut (Oregon 88%, Michigan 69%; {{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}% all-in including Connecticut's 44%-to-92% post-2024 surge, which reflects cross-border 5-cent New York arbitrage). Equally illuminating for our inflation-illusion theme, nominal deposit stagnation erodes real return incentives: Michigan's statutory 10-cent deposit enacted in {{ mi_erosion.enacted_year }} (when BLS CPI-U stood at {{ "%.1f"|format(mi_erosion.bls_cpiu_1978) }}) retained only ${{ "%.3f"|format(mi_erosion.real_value_in_1978_usd) }} of 1978 purchasing power by 2025 (a {{ "%.1f"|format(mi_erosion.real_erosion_pct) }}% real decline, requiring ${{ "%.2f"|format(mi_erosion.equivalent_2025_usd) }} in 2025 USD to match original incentive bite), explaining why Michigan's 69% capture now converges toward 5-cent Maine (69%) and New York (68%).</p>

<figure>
  <div class="fig-label">Figure 5. 2025 U.S. Beverage Container Redemption Rates by Statutory Deposit Value</div>
  {{ svgs.fig5_deposit_return }}
  <figcaption>Source: CRI 2023-2025 state audits across 9 reporting bottle bill states (IA omitted). *Connecticut doubled $0.05 to $0.10 in Jan 2024; 92% reflects NY cross-border arbitrage.</figcaption>
</figure>

<h3>7.1 Cross-State Anatomy of the 2027 CAA EPR Schedules</h3>
<p>Seven states covering {{ "%.2f"|format(pol_epr.epr_population_millions) }}M residents ({{ "%.1f"|format(pol_epr.epr_us_pop_share_pct) }}% U.S. population, U.S. Census Bureau, 2025; {{ "%.1f"|format(pol_epr.combined_drs_or_epr_us_pop_share_pct) }}% combined with DRS) have enacted packaging EPR statutes, led by {{ caa.total_published_line_items }} October 2026 CAA 2027 categories across CA Prelim ({{ caa.schedules.california_2027.row_count }}, CAA 2026a), CO Final ({{ caa.schedules.colorado_2027.row_count }}, CAA 2026b), OR Final ({{ caa.schedules.oregon_2027.row_count }}, CAA 2026c), and WA Startup ({{ caa.schedules.washington_2027_early.row_count }}, CAA 2026d), with ME, MN, and MD pending. Non-EPR EREF tipping benchmarks confirm high disposal fees alone did not trigger EPR, spanning both low-fee states (TX $38-$43/t, FL $52-$53/t) and high-fee non-EPR Northeast/Midwest markets (PA $83.98-$85.45/t, OH $52.28-$62.00/t).</p>

<div class="table-wrap">
  <div class="table-caption">Table 6. Official 2027 CAA Statutory Producer Fee Matrix Across 11 Canonical Packaging Formats ($/lb)</div>
  <table>
    <thead>
      <tr>
        <th style="width:30%">Canonical Packaging Format</th>
        <th style="width:22%">Verbatim CAA Boundary</th>
        <th class="num">CA Base</th>
        <th class="num">CA All-In</th>
        <th class="num">CO Final</th>
        <th class="num">OR Base</th>
        <th class="num">OR Final</th>
        <th class="num">WA Early</th>
      </tr>
    </thead>
    <tbody>
      {% for r in caa.cross_state_canonical_formats %}
      <tr>
        <td>{{ r.format }}</td>
        <td style="color:#64748B">{{ r.archetype_note }}</td>
        <td class="num">{{ fmt_rate(r.ca_2027_base) }}</td>
        <td class="num">{{ fmt_rate(r.ca_2027_all_in) }}</td>
        <td class="num {% if r.co_2027_final >= 0.7 %}amber{% endif %}">{{ fmt_rate(r.co_2027_final) }}</td>
        <td class="num">{{ fmt_rate(r.or_2027_base) }}</td>
        <td class="num {% if r.or_2027_final <= 0 %}teal{% endif %}">{{ fmt_rate(r.or_2027_final) }}</td>
        <td class="num">${{ "%.3f"|format(r.wa_2027_early) }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Source: Circular Action Alliance official October 2026 PDFs. CA All-In layers +$0.03/lb Reuse + $0.26/lb PPMF weight surcharge on plastics (excluding $0.001/component fee). Compostable row maps to rigid ASTM D6400 line items (25_P44P in CA) matching Table 7's Rigid PLA row.</div>
</div>

<p>Table 6 and Figure 6 highlight three divergent statutory designs. Colorado devotes 92 cents per producer dollar directly to collection and MRFs, imposing the widest recyclability gradient ($0.10/lb corrugated and $0.18/lb clear PET vs. $0.62/lb PE film and $2.09/lb foamed EPS), giving Target a {{ "%.1f"|format(panel_by_ticker.TGT.co_2027_rate_per_lb / panel_by_ticker.KO.co_2027_rate_per_lb) }}x higher portfolio fee than Coca-Cola ($0.61/lb vs. $0.18/lb). Oregon devotes 88 cents to sorting and collection while returning ~$80M in one-time reserves in 2027, pushing aluminum (-$0.09/lb) and clear HDPE (-$0.04/lb) into net credits. Conversely, California routes 59 cents to state funds (PPMF, CalRecycle, closure), taxing every plastic component a flat +$0.29/lb plus $0.001/unit: clear PET ($0.41/lb) and polycoated paperboard ($0.36/lb) pay far above plastic-free aluminum ($0.01/lb) and uncoated molded fiber ($0.02/lb), while lightweight sachets absorb steep effective component charges (+$0.0907/lb at 5 g vs. +$0.0012/lb on a 380 g rigid shipper).</p>

<figure>
  <div class="fig-label">Figure 6. Cross-State Statutory 2027 EPR Producer Fee Rates Across Selected Packaging Formats ($/lb)</div>
  {{ svgs.fig6_epr_polymer_rates }}
  <figcaption>Source: Verbatim line items parsed from CAA 2027 PDF schedules (CA Prelim All-In, CO Final, OR Base Pre-Reserve, and OR Final Net of Reserves). Plastic-free fiber and metals sit at or below $0.10/lb, whereas plastic surcharges and maluses reach $0.37-$2.09/lb.</figcaption>
</figure>

<h3>7.2 Evaluating CAA Rates Through Tinbergen's Rule: MRF Cost Recovery vs. Upstream Carbon</h3>
<p>Evaluating Table 7 through Tinbergen's (1952) target-instrument framework resolves an apparent paradox in bio-polymer and polymer pricing. Under California, Colorado, and Oregon enabling statutes, CAA dues are legally constructed as municipal MRF and collection cost-recovery charges rather than Pigouvian upstream carbon taxes. Because compostable PLA represents just {{ "%.4f"|format(comp_emf_share_pct) }}% ({{ "%.1f"|format(comp_emf_mt) }} MT of {{ "{:,.0f}".format(tot_emf_mt) }} MT) of EMF 2026 corporate plastic, lacks U.S. industrial sorting loops, and contaminates clear PET bales, charging PLA above clear PET ($0.44/lb vs. $0.19/lb in OR Final rigid; $0.56/lb vs. $0.19/lb for film; $0.81-$0.97/lb OR Base) is <em>consistent with MRF cost recovery</em>. Viewed against upstream WARM v16 manufacturing carbon damages (U.S. EPA, 2023b; $257.0/MT CO<sub>2</sub> GDP-deflated basis), however, PLA faces {{ "%.2f"|format(or_fin_poly['Compostable PLA (Rigid)'].epr_to_carbon_value_ratio) }}x-{{ "%.2f"|format(or_base_poly['Compostable PLA (Rigid)'].epr_to_carbon_value_ratio) }}x carbon multiples (rigid) and {{ "%.2f"|format(or_fin_poly['Compostable PLA (Film)'].epr_to_carbon_value_ratio) }}x-{{ "%.2f"|format(or_base_poly['Compostable PLA (Film)'].epr_to_carbon_value_ratio) }}x (film), while Colorado EPS pays 6.51x manufacturing carbon damages and 104.7x scrap value. Cost-recovery fee schedules alone cannot simultaneously minimize municipal net sorting deficits and equalize marginal abatement costs across Scope 1 resin production.</p>

<div class="table-wrap">
  <div class="table-caption">Table 7. 2027 CAA Polymer Rates Relative to NREL Bale Values and 2025-USD Manufacturing Carbon Damages (Harmonized Rigid &amp; Film PLA)</div>
  <table>
    <thead>
      <tr>
        <th>Polymer Reference Row</th>
        <th class="num">NREL LF (kt)</th>
        <th class="num">Scrap ($/MT)</th>
        <th class="num">Mfg C ($/st)</th>
        <th class="num">CA $/lb</th>
        <th class="num">CA C-Mult</th>
        <th class="num">CO $/lb</th>
        <th class="num">CO Scrap-X</th>
        <th class="num">CO C-Mult</th>
        <th class="num">OR Fin</th>
        <th class="num">OR Fin C-X</th>
        <th class="num">OR Base</th>
        <th class="num">OR Base C-X</th>
      </tr>
    </thead>
    <tbody>
      {% for r in polymer_table_rows %}
      <tr{% if 'PLA' in r.polymer or 'LDPE' in r.polymer or 'PS' in r.polymer %} class="emph"{% endif %}>
        <td>{{ r.polymer }}</td>
        <td class="num">{{ "{:,}".format(r.nrel_kt) if r.nrel_kt else "-" }}</td>
        <td class="num">{{ "${:.0f}".format(r.bale_mid) if r.bale_mid else "None" }}</td>
        <td class="num">{{ "${:.0f}".format(r.cval_st) if r.cval_st else "None" }}</td>
        <td class="num">${{ "%.2f"|format(r.ca_rate) }}</td>
        <td class="num">{{ "%.2f"|format(r.ca_cx) ~ "x" if r.ca_cx is not none else "-" }}</td>
        <td class="num">${{ "%.2f"|format(r.co_rate) }}</td>
        <td class="num">{{ "%.1f"|format(r.co_bx) ~ "x" if r.co_bx is not none else "-" }}</td>
        <td class="num {% if (r.co_cx or 0) >= 2.0 %}amber{% endif %}">{{ "%.2f"|format(r.co_cx) ~ "x" if r.co_cx is not none else "-" }}</td>
        <td class="num {% if r.or_fin_rate < 0 %}teal{% endif %}">{{ fmt_rate(r.or_fin_rate) }}</td>
        <td class="num">{{ "%.2f"|format(r.or_fin_cx) ~ "x" if r.or_fin_cx is not none else "-" }}</td>
        <td class="num">${{ "%.2f"|format(r.or_base_rate) }}</td>
        <td class="num {% if (r.or_base_cx or 0) >= 2.0 %}amber{% endif %}">{{ "%.2f"|format(r.or_base_cx) ~ "x" if r.or_base_cx is not none else "-" }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: Verbatim CAA line items match Table 6 cleanly, separating PLA Rigid (25_P44P: $0.37 CA, $0.27 CO, $0.44 OR Fin, $0.81 OR Base) from PLA Film (25_P45P: $0.53 CA, $0.27 CO, $0.56 OR Fin, $0.97 OR Base). Mfg C ($/st) equals WARM v16 |source_reduction| MTCO2e/st multiplied by $257.0/MT (2025 USD, 2.0% GDP-deflated). WARM v16 omits PVC.</div>
</div>

<h3>7.3 Unit-Level Substitution Economics: Stylized Landed TCO Parameters &amp; Boundary Sensitivity</h3>
<p>Producers respond not to EPR dues in isolation, but to landed Total Cost of Ownership (TCO) combining Bill of Materials (BOM), inbound converter-to-filler freight cube density, warehousing ($22/pallet/month, 1 month), and statutory EPR fees across a 600-mile truckload haul ($3.25/mile spot dry-van benchmark across 26 pallets/load; $1,950/truckload). Because empty shippers and tubs nest densely on the inbound leg to the filler (48 to 216/pallet for EPS to fiber) whereas filled, sealed cold-chain shippers no longer nest on outbound customer distribution, freight cube savings occur strictly on the inbound leg (unlike glass bottles to aluminum cans, which shed container mass on both legs). Table 8 documents all stylized archetype inputs and jurisdiction-specific outputs for three canonical transitions at 1,000 units, alongside foodserviceware classification and cold-chain thermal equivalence stress tests.</p>

<div class="table-wrap">
  <div class="table-caption">Table 8. Stylized Landed TCO Archetype Parameters &amp; 600-Mile Inbound Substitution Outcomes (Per 1,000 Units)</div>
  <table>
    <thead>
      <tr>
        <th style="width:26%">Canonical Swap Scenario</th>
        <th style="width:27%">Stylized Inputs (Inc. &rarr; Alt.)</th>
        <th class="num">CA Sav.</th>
        <th class="num">CO Sav.</th>
        <th class="num">OR Fin Sav.</th>
        <th class="num">CO BE / OR BE</th>
        <th class="num">CO2e Delta</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong>EPS Shipper &rarr; Nestable Fiber</strong><br/><span style="color:#64748B">Baseline equal-thermal spec</span></td>
        <td>BOM ${{ "%.2f"|format(tco_param_rows[0].inc_bom) }}&rarr;${{ "%.2f"|format(tco_param_rows[0].alt_bom) }}; {{ "%.0f"|format(tco_param_rows[0].inc_wt_g) }}&rarr;{{ "%.0f"|format(tco_param_rows[0].alt_wt_g) }}g; {{ tco_param_rows[0].inc_pallet }}&rarr;{{ tco_param_rows[0].alt_pallet }}/plt</td>
        <td class="num teal">+${{ "{:,.0f}".format(swap_rows[0].savings_1k) }}</td>
        <td class="num teal">+${{ "{:,.0f}".format(swap_rows[1].savings_1k) }}</td>
        <td class="num teal">+${{ "{:,.0f}".format(swap_rows[2].savings_1k) }}</td>
        <td class="num">0 mi / 0 mi</td>
        <td class="num teal">-{{ "%.1f"|format(swap_rows[0].co2_red_pct) }}%</td>
      </tr>
      <tr>
        <td><em>&nbsp;&nbsp;Cold-chain stress sensitivity</em><br/><span style="color:#64748B">+$0.40 gel/liner; 160/plt; 700g</span></td>
        <td>BOM $2.40&rarr;$3.25; 380&rarr;700g; 48&rarr;160/plt</td>
        <td class="num teal">+${{ "{:,.0f}".format(cold_stress.ca.savings_1k) }}</td>
        <td class="num teal">+${{ "{:,.0f}".format(cold_stress.co.savings_1k) }}</td>
        <td class="num teal">+${{ "{:,.0f}".format(cold_stress.or.savings_1k) }}</td>
        <td class="num">0 mi (CA {{ "%.0f"|format(cold_stress.ca.breakeven_mi) }} mi)</td>
        <td class="num">-</td>
      </tr>
      <tr>
        <td><strong>PP #5 Tub &rarr; Molded Fiber Tub</strong><br/><span style="color:#64748B">General carton rate ($0.10 CO, $0.02 OR)</span></td>
        <td>BOM ${{ "%.2f"|format(tco_param_rows[1].inc_bom) }}&rarr;${{ "%.2f"|format(tco_param_rows[1].alt_bom) }}; {{ "%.0f"|format(tco_param_rows[1].inc_wt_g) }}&rarr;{{ "%.0f"|format(tco_param_rows[1].alt_wt_g) }}g; {{ tco_param_rows[1].inc_pallet }}&rarr;{{ tco_param_rows[1].alt_pallet }}/plt</td>
        <td class="num teal">+${{ "%.2f"|format(swap_rows[3].savings_1k) }}</td>
        <td class="num amber">{{ ("+$" if swap_rows[4].savings_1k >= 0 else "-$") ~ "%.2f"|format(swap_rows[4].savings_1k|abs) }}</td>
        <td class="num amber">{{ ("+$" if swap_rows[5].savings_1k >= 0 else "-$") ~ "%.2f"|format(swap_rows[5].savings_1k|abs) }}</td>
        <td class="num" style="white-space:nowrap">{{ swap_rows[4].breakeven }} / {{ swap_rows[5].breakeven }}</td>
        <td class="num teal">-{{ "%.1f"|format(swap_rows[3].co2_red_pct) }}%</td>
      </tr>
      <tr>
        <td><em>&nbsp;&nbsp;Foodserviceware class sensitivity</em><br/><span style="color:#64748B">CAA serviceware ($0.35 CO, $0.43 OR)</span></td>
        <td>Same spec under CO/OR foodserviceware rate</td>
        <td class="num teal">+${{ "%.2f"|format(swap_rows[3].savings_1k) }}</td>
        <td class="num amber">-${{ "%.2f"|format(fsw_tub.co.savings_1k|abs) }}</td>
        <td class="num amber">-${{ "%.2f"|format(fsw_tub.or.savings_1k|abs) }}</td>
        <td class="num" style="white-space:nowrap">{{ "{:,.0f}".format(fsw_tub.co.breakeven_mi) }} mi / {{ "{:,.0f}".format(fsw_tub.or.breakeven_mi) }} mi</td>
        <td class="num">-</td>
      </tr>
      <tr>
        <td><strong>Flint Glass &rarr; Aluminum Can</strong><br/><span style="color:#64748B">25%&rarr;68% PCR; 90% RR</span></td>
        <td>BOM ${{ "%.2f"|format(tco_param_rows[2].inc_bom) }}&rarr;${{ "%.2f"|format(tco_param_rows[2].alt_bom) }}; {{ "%.0f"|format(tco_param_rows[2].inc_wt_g) }}&rarr;{{ "%.0f"|format(tco_param_rows[2].alt_wt_g) }}g; {{ tco_param_rows[2].inc_pallet }}&rarr;{{ tco_param_rows[2].alt_pallet }}/plt</td>
        <td class="num teal">+${{ "%.0f"|format(swap_rows[6].savings_1k) }}</td>
        <td class="num teal">+${{ "%.0f"|format(swap_rows[7].savings_1k) }}</td>
        <td class="num teal">+${{ "%.0f"|format(swap_rows[8].savings_1k) }}</td>
        <td class="num">0 mi / 0 mi</td>
        <td class="num teal">-{{ "%.1f"|format(swap_rows[6].co2_red_pct) }}%</td>
      </tr>
    </tbody>
  </table>
  <div class="table-note">Notes: All unit BOM ($/unit), pallet counts, inbound truckload rate ($3.25/mi across 26 pallets), and storage ($22/plt/mo) are stylized engineering presets. Baseline shipper and retail tub transitions apply non-serviceware paper packaging rates in CO ($0.10/lb) and OR Final ($0.02/lb); classifying the 32 oz tub as CAA foodserviceware ($0.35/lb CO, $0.43/lb OR Final) imposes a +${{ "%.2f"|format(fsw_tub.or.epr_increase_1k) }} to +${{ "%.2f"|format(fsw_tub.co.epr_increase_1k) }}/1k net EPR penalty above PP #5 (a +${{ "%.2f"|format(fsw_tub.co.swing_vs_carton_1k) }} to +${{ "%.2f"|format(fsw_tub.or.swing_vs_carton_1k) }}/1k swing vs. general carton rates; +${{ "%.2f"|format(fsw_tub.or.nomod_epr_increase_1k) }}/1k net penalty unmodulated OR, {{ "{:,.0f}".format(fsw_tub.or.nomod_breakeven_mi) }} mi BE).</div>
</div>

<p>Replacing a rigid EPS cold shipper ($2.40 BOM, 380 g, 48 units/pallet) with a nestable uncoated molded fiber shipper ($2.85 BOM, 550 g, 216 units/pallet, 85% PCR) achieves origin savings (0-mile break-even) across all three states via a 4.5x inbound pallet-density improvement, delivering net TCO savings of ${{ "{:,.0f}".format(swap_rows[0].savings_1k) }}/1k units in CA, ${{ "{:,.0f}".format(swap_rows[1].savings_1k) }}/1k in CO, and ${{ "{:,.0f}".format(swap_rows[2].savings_1k) }}/1k in OR (-{{ "%.1f"|format(swap_rows[0].co2_red_pct) }}% CO<sub>2</sub>e). Under an explicit cold-chain functional-equivalence stress test (assuming thicker fiber walls or added phase-change gel packs raise BOM to $3.25, mass to 700 g, and reduce nesting to 160/pallet to match EPS thermal hold time), California break-even shifts modestly to {{ "%.0f"|format(cold_stress.ca.breakeven_mi) }} miles while net 600-mile inbound savings remain +${{ "{:,.0f}".format(cold_stress.ca.savings_1k) }}/1k in CA, +${{ "{:,.0f}".format(cold_stress.co.savings_1k) }}/1k in CO, and +${{ "{:,.0f}".format(cold_stress.or.savings_1k) }}/1k in OR (outbound fulfilled refrigerant weight remains flat per parcel). Swapping flint glass bottles for 12 oz aluminum cans breaks even at origin across states, saving ${{ "%.0f"|format(glass_min.savings_1k) }}/1k in {{ glass_min.jurisdiction.split(' ')[0] }} to ${{ "%.0f"|format(glass_max.savings_1k) }}/1k in {{ glass_max.jurisdiction.split(' ')[0] }} (${{ "%.0f"|format(glass_mid.savings_1k) }}/1k in CA; -{{ "%.1f"|format(swap_rows[6].co2_red_pct) }}% CO<sub>2</sub>e). Conversely, replacing a dense PP #5 retail tub ($0.42 vs. $0.46 BOM) breaks even at origin in CA (+${{ "%.2f"|format(pp_ca_origin_save) }}/1k at origin; +${{ "%.2f"|format(swap_rows[3].savings_1k) }}/1k at 600 mi from CA's flat plastic and component fees) while requiring hauls exceeding {{ swap_rows[4].breakeven }} in CO and {{ swap_rows[5].breakeven }} in OR under non-serviceware paper carton rates; under CO/OR foodserviceware classification ($0.35-$0.43/lb), higher EPR fees push break-even past {{ "{:,.0f}".format(fsw_tub.or.breakeven_mi) }}-{{ "{:,.0f}".format(fsw_tub.co.breakeven_mi) }} miles (-${{ "%.2f"|format(fsw_tub.co.savings_1k|abs) }}/1k at 600 mi).</p>

<h2>8. Policy Architecture, Market Incidence, and Methodological Limitations</h2>
<h3>8.1 Policy Architecture Under Tinbergen's Rule</h3>
<p>Empirical alignment across federal mass flows, corporate financials, and statutory fees confirms that resolving split packaging incentives requires instrument parity rather than undifferentiated mandates (Tinbergen, 1952; Walls and Palmer, 2001). Cost-recovery EPR schedules cleanly internalize MRF sorting deficits and contamination drag when modulated strictly on actual recyclability, yet they distort carbon incentives on emerging bio-polymers and fail to address uncompensated {{ "%.0f"|format(trp.lost_at_household_pct) }}% household bin losses. Combining three complementary instruments resolves those trade-offs: (i) nationally harmonized 10-cent deposit return systems indexed automatically to CPI-U to prevent the -79.7% real erosion observed in Michigan since 1978 and eliminate cross-border arbitrage; (ii) operational EPR allocation on the Colorado (92c/$1) and Oregon (88c/$1) model moving MRFs onto fee-for-service sorting contracts shielded from Wastepaper PPI shocks; and (iii) separate upstream carbon or virgin-feedstock pricing alongside WARM-calibrated source-reduction bonuses prioritizing high-leverage aluminum ({{ "%.2f"|format(pig.stream_carbon_leverage[0].carbon_to_mass_leverage) }}x) over low-leverage glass ({{ "%.2f"|format(pig.stream_carbon_leverage[4].carbon_to_mass_leverage) }}x).</p>

<h3>8.2 Market Incidence, Capital Allocation, and Producer Design Response</h3>
<p>Statutory EPR incidence falls asymmetrically across downstream portfolios and value-chain tiers. Keeping legal obligation on brand owners rather than upstream converters forces internal trade-offs at the design table, creating a {{ "%.1f"|format(panel_by_ticker.TGT.co_2027_rate_per_lb / panel_by_ticker.KO.co_2027_rate_per_lb) }}x fee spread in Colorado between flexible-film retailers ($0.61/lb) and clear-PET bottlers ($0.18/lb), while California's flat surcharge + component fee raises costs sharply on plastic-lined paperboard ($0.36/lb) and lightweight flexible sachets (+$0.091/lb component adder at 5 g). Where moisture-barrier food-spoilage penalties are low, uncoated mono-material molded fiber ($0.02/lb CA), corrugated fiber ($0.03-$0.10/lb), aluminum, and clear PET/HDPE with high nesting density dominate on both risk-adjusted capital returns and EPR incidence. Mandating inflation-adjusted intensity disclosures alongside absolute virgin resin tonnages eliminates CPI denominator distortion in corporate ESG reporting.</p>

<h3>8.3 Explicit Identification Boundaries and Caveats</h3>
<div class="table-wrap">
  <div class="table-caption">Table 9. Explicit Identification Boundaries, Caveats, and Non-Extrapolation Guardrails</div>
  <table>
    <thead>
      <tr>
        <th style="width:28%">Analytical Dimension</th>
        <th style="width:72%">Boundary, Caveat, and Non-Extrapolation Guardrail</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong>Packaging vs. All-Plastic Denominator</strong></td>
        <td>EPA SMM tracks C&amp;P packaging only (10.09M st LF, 37.4% of EPA's 26.97M st all-MSW plastic LF, 13.6% recyc), whereas NREL's bottom-up waste audits capture all post-consumer plastics across durables, buildings, and packaging (37.7M MT LF, ~5% recyc); direct cross-dataset division is avoided.</td>
      </tr>
      <tr>
        <td><strong>Global Revenue, FX &amp; Refranchising</strong></td>
        <td>SEC/EMF intensities match global consolidated revenues to global weights; Broad USD appreciation (+6.0% 2019-2025) overstates real intensity growth in foreign-heavy CPGs, and refranchising at KO explains its 12.6 pp gap above physical unit-case intensity (+2.11%), though 7/7 firms reporting 10-K MD&amp;A organic volumes confirm Sector-CPI directionality (SBUX, WMT n/r).</td>
      </tr>
      <tr>
        <td><strong>Scope 2 Converter Omission</strong></td>
        <td>EPA GHGRP measures Scope 1 direct emissions only; excluding purchased grid electricity (Scope 2) in downstream molding and extrusion widens the apparent 39.4x resin-to-converter gap.</td>
      </tr>
      <tr>
        <td><strong>EPA SMM Truncation &amp; Scrap Trade</strong></td>
        <td>EPA C&amp;P data ends in 2018, omitting post-COVID e-commerce shifts and China's 2018 National Sword scrap-export ban not captured in OWID CO2 trade shares. Full-series OLS checks span 1980-2018 (n = 8, df = 6) and 2000-2018 (n = 6, df = 4) with uneven EPA snapshot intervals.</td>
      </tr>
      <tr>
        <td><strong>NERC Sparse Sample &amp; Flat Cost</strong></td>
        <td>First-difference MRF correlations exclude the missing-2023 jump (n = 10 total, including n = 6 adjacent 1Q pairs after early semi-annual spacing; per-quarter normalized r = 0.8067, p = 0.0048) and hold Q2 2024 $89.73/t sorting cost fixed across 2020-2025.</td>
      </tr>
      <tr>
        <td><strong>Capital Intensity &amp; TCO Presets</strong></td>
        <td>ROIC, Tangible ROIC (24.17% Big-3 Waste vs. 13.34% Converters after stripping GW+Int%A), and EBIT/PP&amp;E separate asset-heavy landfills from roll-up D&amp;A at CWST (n = 1). Section 7.3 TCO transitions model the inbound empty-nesting leg only and report CO/OR foodserviceware rate sensitivity ($0.35-$0.43/lb).</td>
      </tr>
    </tbody>
  </table>
</div>

<h2>References</h2>
<div class="refs">
  <p>Brooks, Amy L., Shunli Wang, and Jenna R. Jambeck. 2018. "The Chinese Import Ban and Its Impact on Global Plastic Waste Trade." <em>Science Advances</em> 4 (6): eaat0131.</p>
  <p>Bureau of Labor Statistics (BLS). 2026. <em>Producer Price Index and Consumer Price Index Public API v1 (WPU066, WPU0912, WPU091503, WPU0561, CUUR0000SA0, CUUR0000SAF11, CUUR0000SEFV, CUUR0000SACL1E, CUUR0000SEGB, 1978-2025)</em>. U.S. Department of Labor. https://www.bls.gov/data/</p>
  <p>Calcott, Paul, and Margaret Walls. 2000. "Can Downstream Waste Disposal Policies Encourage Upstream 'Design for Environment'?" <em>American Economic Review</em> 90 (2): 233-237.</p>
  <p>Calcott, Paul, and Margaret Walls. 2005. "Waste, Recycling, and 'Design for Environment': Roles for Markets and Policy Instruments." <em>Resource and Energy Economics</em> 27 (4): 287-305.</p>
  <p>Circular Action Alliance (CAA). 2026a. <em>California SB 54 Preliminary 2027 Producer Fee Schedule Scenarios (Low / Moderate / High)</em>. https://circularactionalliance.org/</p>
  <p>Circular Action Alliance (CAA). 2026b. <em>Colorado HB 22-1355 Official Final 2027 Producer Dues Schedule</em>. https://circularactionalliance.org/</p>
  <p>Circular Action Alliance (CAA). 2026c. <em>Oregon SB 582 Official Final 2027 Base and Eco-Modulated Producer Fee Schedule</em>. https://circularactionalliance.org/</p>
  <p>Circular Action Alliance (CAA). 2026d. <em>Washington SB 5284 Early Conceptual 2027 Producer Fee Estimates</em>. https://circularactionalliance.org/</p>
  <p>Container Recycling Institute (CRI). 2025. <em>Bottle Bill Resource Guide: State Beverage Container Redemption Audits (2023-2025)</em>. https://www.container-recycling.org/</p>
  <p>Ellen MacArthur Foundation (EMF). 2026. <em>The Global Commitment 2026 Progress Report Data Sheet</em>. https://gc-data.emf.org/</p>
  <p>Environmental Research &amp; Education Foundation (EREF). 2024. <em>Analysis of MSW Landfill Tipping Fees (2018-2024)</em>. https://erefdn.org/analyzing-msw-landfill-tipping-fees/</p>
  <p>Federal Reserve Board. 2026. <em>Nominal Broad U.S. Dollar Index (DTWEXBGS, 2019-2025)</em>. FRED, Federal Reserve Bank of St. Louis. https://fred.stlouisfed.org/series/DTWEXBGS</p>
  <p>Fullerton, Don, and Thomas C. Kinnaman. 1995. "Garbage, Recycling, and Illicit Burning or Dumping." <em>Journal of Environmental Economics and Management</em> 29 (1): 78-91.</p>
  <p>Fullerton, Don, and Thomas C. Kinnaman. 1996. "Household Responses to Pricing Garbage by the Bag." <em>American Economic Review</em> 86 (4): 971-984.</p>
  <p>Fullerton, Don, and Ann Wolverton. 2000. "Two Generalizations of a Deposit-Refund System." <em>American Economic Review</em> 90 (2): 238-242.</p>
  <p>Heller, Martin C., Susan E. M. Selke, and Gregory A. Keoleian. 2019. "Mapping the Influence of Food Waste in Food Packaging Environmental Performance Assessments." <em>Journal of Industrial Ecology</em> 23 (2): 480-495.</p>
  <p>Kinnaman, Thomas C. 2006. "Policy Watch: Examining the Justification for Residential Recycling." <em>Journal of Economic Perspectives</em> 20 (4): 219-232.</p>
  <p>Kinnaman, Thomas C., Takayoshi Shinkuma, and Masashi Yamamoto. 2014. "The Socially Optimal Recycling Rate: Evidence from Japan." <em>Journal of Environmental Economics and Management</em> 68 (1): 54-70.</p>
  <p>Kronmal, Richard A. 1993. "Spurious Correlation and the Fallacy of the Ratio Standard Revisited." <em>Journal of the Royal Statistical Society Series A</em> 156 (3): 379-392.</p>
  <p>Milbrandt, Anelia, Kamyria Coney, Alex Badgett, and Gregg T. Beckham. 2022. "Quantification and Evaluation of Plastic Waste in the United States." <em>Resources, Conservation and Recycling</em> 183: 106363.</p>
  <p>Northeast Recycling Council (NERC). 2020-2025. <em>Blended Value of a Ton of Recyclables Reports (Quarterly Series)</em>. https://nerc.org/news-and-updates/press-releases</p>
  <p>Our World in Data (OWID). 2025. <em>CO2 and Greenhouse Gas Emissions Dataset (Territorial and Consumption CO2, 1960-2024)</em>. https://ourworldindata.org/co2-emissions</p>
  <p>Palmer, Karen, Hilary Sigman, and Margaret Walls. 1997. "The Cost of Reducing Municipal Solid Waste." <em>Journal of Environmental Economics and Management</em> 33 (2): 128-150.</p>
  <p>Palmer, Karen, and Margaret Walls. 1997. "Optimal Policies for Solid Waste Disposal: Taxes, Subsidies, and Standards." <em>Journal of Public Economics</em> 65 (2): 193-205.</p>
  <p>The Recycling Partnership (TRP). 2024. <em>State of Recycling: Present and Future of Residential Recycling in the U.S.</em> https://recyclingpartnership.org/residential-recycling-report/</p>
  <p>Tinbergen, Jan. 1952. <em>On the Theory of Economic Policy</em>. Amsterdam: North-Holland Publishing Company.</p>
  <p>U.S. Census Bureau. 2025. <em>Annual Estimates of the Resident Population (NST-EST2024-ALLDATA)</em>.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2020. <em>Advancing Sustainable Materials Management: 2018 Fact Sheet &amp; Containers and Packaging Data Tables</em>. Washington, D.C.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2023a. <em>Report on the Social Cost of Greenhouse Gases: Estimates Incorporating Recent Scientific Advances</em>. Washington, D.C.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2023b. <em>Waste Reduction Model (WARM) Version 16 Documentation</em>. Washington, D.C.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2024. <em>Greenhouse Gas Reporting Program (GHGRP) Envirofacts API</em>. Washington, D.C.</p>
  <p>U.S. Securities and Exchange Commission (SEC). 2026. <em>EDGAR XBRL CompanyFacts API and Form 10-K / Form 20-F Filings (FY2019-FY2025)</em>. Washington, D.C.</p>
  <p>Walls, Margaret, and Karen Palmer. 2001. "Upstream Pollution, Downstream Waste Disposal, and the Design of Comprehensive Environmental Policies." <em>Journal of Environmental Economics and Management</em> 41 (1): 94-108.</p>
  <p>World Bank. 2025. <em>World Development Indicators API (NY.GDP.MKTP.KD, NE.CON.PRVT.KD, SP.POP.TOTL, NY.GDP.DEFL.ZS, 1960-2025)</em>. https://data.worldbank.org/</p>
</div>

</body>
</html>
"""


MD_TEMPLATE = r"""---
title: "The Political Economy of U.S. Packaging Waste: Split Incentives, Unpriced Externalities, and the 2027 Statutory Pricing Regime"
author: "Conner Kupferberg (connerkup@gmail.com)"
date: "December 2026"
subtitle: "Empirical Working Paper v2.1 | Code & Open Data: https://github.com/connerkup/ecometrics"
---

*Funding and Conflict of Interest Disclosure: This working paper is independent research and received no corporate, foundation, or external funding. The author works professionally in the sustainable packaging sector. All empirical metrics derive exclusively from public federal, corporate, and statutory filings reproducible via the accompanying open-source repository; Section 7.3 unit-level transitions represent stylized parametric sensitivity scenarios rather than proprietary commercial quotes.*

## Abstract

Between 1960 and 2018, the United States expanded real GDP by {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% while decoupling packaging landfill mass for paperboard and ferrous steel; paperboard landfilled per $1 billion of real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% after 1980, whereas packaging plastic landfilled per unit of output rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% ({{ "%.1f"|format(mats_fate.plastic.summary.recycling_rate_2018_pct) }}% packaging recycling vs. {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% paperboard; within EPA MSW accounts, packaging represents {{ "%.1f"|format(fate.packaging_share_of_epa_landfilled_plastics_2018_pct) }}% of landfilled plastics, while bottom-up NREL audits put total economy-wide U.S. post-consumer plastic landfilling across durables, construction, and packaging at {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }}M metric tonnes at ~5% recycling). Linking {{ catalog.sources|length }} federal, corporate, and statutory datasets across {{ emf.company_count }} EMF signatories, {{ sec.company_count + sec_waste_count }} SEC EDGAR filers, {{ up.active_facility_count }} active EPA GHGRP plants, 1,333 landfills, and {{ caa.total_published_line_items }} CAA 2027 EPR items establishes four results: (1) sector-matched BLS CPI deflation flips {{ flipped_sector_count }} of {{ panel_count }} U.S. CPGs ({{ flipped_sector_tickers }}) to real packaging intensity growth, corroborated across all {{ mda_reported_count }} firms reporting Form 10-K organic volume/traffic metrics (including Coca-Cola at +{{ "%.2f"|format(ko_phys_per_case_chg_pct) }}% plastic per unit case); (2) Big-3 landfill operators earn {{ fmt_half_up(big3_m.median_op_margin_pct, 1) }}% EBIT margins and {{ fmt_half_up(big3_m.median_ebitda_margin_pct, 1) }}% EBITDA margins on {{ fmt_half_up(big3_m.median_capex_pct_rev, 1) }}% CapEx intensity ({{ "%.2f"|format(big3_m.median_roic_pct) }}% ROIC; {{ "%.2f"|format(big3_m.median_rotic_pct) }}% Tangible ROIC after stripping acquisition goodwill and intangibles, +{{ "%.1f"|format(rotic_big3_vs_conv_pct) }}% above converters at {{ "%.2f"|format(conv_m.median_rotic_pct) }}%), while NERC MRF net revenue tracks Wastepaper PPI (r = {{ "%.2f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}; per-quarter normalized diff r = {{ "%.2f"|format(mrf_corr.r_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}, n = {{ mrf_corr.diff_pair_count_ex_2023_gap }}); (3) updating EPA 2.0% SC-GHG via BEA/World Bank GDP deflators (${{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }}/t CO2, ${{ "%.1f"|format(sc_basis.sc_ch4_2025_usd_per_mt) }}/t CH4) shows ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B Scope 1 damages across {{ up.matched_converter_facility_count }} converter sites ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of EBIT) and ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B across landfills; and (4) evaluated via Tinbergen's Rule, 2027 CAA MRF cost-recovery fees diverge from manufacturing carbon damages, pricing unrecyclable PLA above PET (consistent with lacking MRF sortation at {{ "%.4f"|format(comp_emf_share_pct) }}% adoption, yet 1.40x-3.08x above Oregon manufacturing carbon damages).

**JEL Codes:** Q53, Q58, L65, H23, D22 | **Interactive Companion:** https://ecometrics.connerkupferberg.com/

## 1. Introduction, Denominator Scope, and Economics Literature

Within U.S. EPA Containers & Packaging accounts (1960-2018), corrugated cardboard reached {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% recycling and steel cans reached {{ "%.1f"|format(mats_fate.steel.summary.recycling_rate_2018_pct) }}%, whereas packaging plastics posted {{ "%.1f"|format(mats_fate.plastic.summary.recycling_rate_2018_pct) }}% recovery with {{ "{:,}".format(mats_fate.plastic.summary.landfilled_2018_kt|int) }} kt landfilled ({{ "%.1f"|format(fate.packaging_share_of_epa_landfilled_plastics_2018_pct) }}% of EPA's {{ "%.2f"|format(fate.us_all_msw_plastics_2018_landfilled_kt / 1000.0) }}M st all-MSW plastic landfill total and {{ "%.1f"|format(fate.packaging_share_of_epa_generated_plastics_2018_pct) }}% of generation). Bottom-up regional audits by NREL estimate higher economy-wide post-consumer plastic waste across durables, construction, and packaging at {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }}M metric tonnes ({{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }}M short tons, ~5% recycling; Milbrandt et al., 2022); the two methodologies are kept strictly separated without cross-dataset division. Anchored in Palmer and Walls (1997), Fullerton and Wolverton (2000), Calcott and Walls (2000, 2005), Fullerton and Kinnaman (1995, 1996), Walls and Palmer (2001), Kinnaman (2006), Kinnaman, Shinkuma, and Yamamoto (2014), and Tinbergen (1952), this study tests why split incentives leave plastic disposal unpriced and how CAA's 226 published 2027 cost-recovery schedules interact with carbon damages.

## 2. Data Architecture and Methodology

**Table 1. Primary Empirical Data Sources and Normalization Boundaries**

| Source & System of Record | Empirical Scope & Observations | Period | Key Harmonization Applied |
|---|---|---|---|
| EMF Global Commitment | {{ emf.company_count }} signatories (weight, PCR %, D4R %, recyclable %, 17-resin mix) | 2018-2025 | Zero scrubbing; M&A split; 17-to-6 resin crosswalk |
| SEC EDGAR XBRL 10-K/20-F | {{ sec.company_count + sec_waste_count }} public issuers (12 converters, 8 branded CPGs, 2 retailers, 4 waste) | 2018-2025 | Extracts EBIT, D&A, CapEx, GW+Intangibles, Net PP&E |
| US EPA GHGRP | {{ up.active_facility_count }} active US plants (71 zero sites excluded); 1,333 MSW landfills | 2019-2023 | Scope 1 only; separates BIO-CO2 & AR4 CH4 (GWP=25) |
| US EPA SMM & WARM v16 | 8 C&P fate tables; 12 WARM v16 packaging GHG & energy factors | 1960-2018; 2023 | Excludes Wood & Other from MRF denominator |
| World Bank, OWID & BLS APIs | Real GDP, NY.GDP.DEFL.ZS GDP deflator, OWID CO2; 9 PPI/CPI series | 1960-2025 | CPI-U plus 4 sector CPI deflators |
| NERC, EREF, NREL & TRP | {{ mrf_corr.quarter_count }} MRF quarters; EREF gate rates; NREL; TRP 2024 | 2018-2025 | Ex-2023-gap first diffs (n={{ mrf_corr.diff_pair_count_ex_2023_gap }}); NREL MT to short tons |
| EPA SC-GHG & CAA 2027 Schedules | Nov 2023 SC-CO2/SC-CH4; {{ caa.total_published_line_items }} CAA items; 10 DRS states; Census 2024 | 2023-2027 | 2020-to-2025 GDP deflator (1.2236x); verbatim CA/CO/OR/WA |

$$\varepsilon_m^{\text{gen},Y} = \frac{\ln(G_{m,t_1} / G_{m,t_0})}{\ln(Y_{t_1} / Y_{t_0})}, \qquad \varepsilon_m^{\text{lf},Y} = \frac{\ln(L_{m,t_1} / L_{m,t_0})}{\ln(Y_{t_1} / Y_{t_0})}, \qquad \ln(L_{m,t}) = \alpha_m + \beta_m^{\text{OLS}} \ln(Y_t) + u_{m,t} \qquad (1)$$

$$I_{i,y_1}^{\text{real}} = \frac{W_{i,y_1}}{R_{i,y_1} \cdot (P_{i,y_0}/P_{i,y_1})}, \qquad \Delta\% I_i^{\text{real}} = \left(\frac{I_{i,y_1}^{\text{real}}}{I_{i,y_0}^{\text{nom}}} - 1\right) \times 100 \qquad (2)$$

$$D_{2025}^{2.0\%} = M_{\text{CO2}} \cdot \text{USD }{{ "%.1f"|format(sc_basis.sc_co2_2025_usd_per_mt) }} + \frac{E_{\text{CH4,CO2e}}}{25} \cdot \text{USD }{{ "%.1f"|format(sc_basis.sc_ch4_2025_usd_per_mt) }} \qquad (3)$$

$$r_{\text{CA,eff}} = \min(r_{\text{base}}, 0.29) + \max(0, r_{\text{base}} - 0.29) f_{\text{eco}}(\text{PCR}, \text{D4R}), \quad \text{Fee}_{\text{CA}} = \text{LB} \cdot r_{\text{CA,eff}} + 0.001 \cdot \text{Units}_{\text{plastic}} \qquad (4)$$

$$\rho_{p,j}^{C} = \frac{2,000 \cdot r_{p,j}}{|\text{WARM}_{p,\text{SR}}| \cdot \text{SC-CO}_{2,2025}}, \qquad \rho_{p,j}^{\text{scrap}} = \frac{2,204.62 \cdot r_{p,j}}{\text{Price}_{p,\text{NREL}}} \qquad (5)$$

## 3. Fifty-Eight Years of Packaging Divergence (1960-2018)

From 1980 to 2018, paperboard landfilled per $1B real GDP (World Bank, 2025) fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% ({{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons removed via {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% incremental capture), while plastic packaging landfilled per $1B real GDP rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% as {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of incremental tonnage went to landfills. Between 2000 and 2018, plastic (+{{ "%.3f"|format(w00.plastic.e_lf_gdp) }}; OLS +{{ "%.3f"|format(w00.plastic.e_lf_gdp_ols) }}), wood pallets (+{{ "%.3f"|format(w00.wood.e_lf_gdp) }}), and aluminum (+{{ "%.3f"|format(w00.aluminum.e_lf_gdp) }} arc; statistically null OLS +{{ "%.3f"|format(w00.aluminum.e_lf_gdp_ols) }}, SE = {{ "%.3f"|format(w00.aluminum.e_lf_gdp_ols_se) }}) show positive arc slopes, leaving plastic as the sole high-volume consumer stream tightly coupled to landfills. Beyond aggregate CO2 trade shares, Brooks, Wang, and Jambeck (2018) highlight how China's 2018 National Sword scrap-import ban terminated export sinks just after the 2018 EPA SMM series ends.

![Figure 1. U.S. Paperboard vs. Plastic Packaging Landfilled per $1B Real GDP (1960-2018)](fig1_macro_split.png)

**Table 2. U.S. C&P Mass Flows, Log-Arc Elasticities, and Log-Linear OLS Slopes (1960-2018)**

| Material | 2018 Gen (kt) | Recyc % | 2018 LF (kt) | e_gen (00-18) | e_lf (80-18) | OLS b_lf 80-18 (SE) | e_lf (00-18) | OLS b_lf 00-18 (SE) | R2 (00-18) | e_cons (00-18) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in elasticity_rows %}| {{ r.label }} | {{ "{:,}".format(r.gen_2018_kt) }} | {{ "%.1f"|format(r.rec_rate_2018) }}% | {{ "{:,}".format(r.lf_2018_kt) }} | {{ "%+.3f"|format(r.e00_gen) }} | {{ "%+.3f"|format(r.e80_lf) }} | {{ "%+.3f"|format(r.e80_lf_ols) }} ({{ "%.3f"|format(r.e80_lf_ols_se) }}) | {{ "%+.3f"|format(r.e00_lf) }} | {{ "%+.3f"|format(r.e00_lf_ols) }} ({{ "%.3f"|format(r.e00_lf_ols_se) }}) | {{ "%.2f"|format(r.e00_lf_ols_r2) }} | {{ "%+.3f"|format(r.e00_cons) }} |
{% endfor %}

## 4. Voluntary Pledges, Sector Deflators, and 10-K Volume Identification (2018-2025)

Removing converter M&A distortion leaves {{ brands_only.company_count }} consistent EMF brands that held plastic mass flat ({{ "%.2f"|format(brands_only.weight_chg_pct) }}%) and raised PCR content to {{ "%.2f"|format(brands_only.weighted_pcr_2025_pct) }}% (-{{ "%.1f"|format(brands_only.virgin_chg_pct|abs) }}% virgin resin). Using sector-matched BLS CPI series flips {{ flipped_sector_count }} of {{ panel_count }} SEC-matched brands ({{ flipped_sector_tickers }}) to worsening real intensity ({{ flipped_cpiu_count }} under CPI-U; Target reverts to -{{ "%.1f"|format(panel_by_ticker.TGT.real_sector_kg_per_1k_chg_pct|abs) }}% under Core Goods CPI). McCormick's +{{ "%.2f"|format(panel_by_ticker.MKC.plastic_wt_chg_pct) }}% mass vs. {{ "%+.2f"|format(panel_by_ticker.MKC.real_cpiu_rev_chg_pct) }}% real CPI-U sales yields {{ "%+.2f"|format(panel_by_ticker.MKC.real_cpiu_kg_per_1k_chg_pct) }}% CPI-U intensity (and {{ "%+.2f"|format(panel_by_ticker.MKC.real_sector_kg_per_1k_chg_pct) }}% under Food-at-Home CPI). Across all {{ mda_reported_count }} firms reporting Form 10-K MD&A organic volume/traffic metrics, 100% align in sign with sector-matched CPI deflation (SBUX and WMT n/r); controlling for +6.04% USD appreciation (DTWEXBGS; Federal Reserve Board, 2026), Coca-Cola's cumulative {{ "%.1f"|format(ko_row.mda_cum_fx_pct) }}% EM FX headwind and -4.0% bottler refranchising drag explain why its +{{ "%.2f"|format(ko_phys_per_case_chg_pct) }}% physical unit-case intensity (+{{ "%.2f"|format(ko_unit_case_chg_pct) }}% cases, 30.3B to 33.8B) sits 12.6 pp below its +{{ "%.1f"|format(ko_row.real_sector_kg_per_1k_chg_pct) }}% Food-CPI revenue intensity.

![Figure 2. Nominal vs. Sector-Matched BLS CPI Deflated Packaging Intensity Across 9 U.S. CPGs](fig2_cpg_cpi_decoupling.png)

**Table 3. Real CPI-Deflated Intensity, 10-K Volume Checks, and Statutory EPR Rates Across 9 U.S. CPGs**

| Ticker | Window | Matched Index | Plastic Wt | Nom. Rev | Nom. kg/$1k | CPI-U | Sect. CPI | 10-K Vol | Virgin t/$1M EBIT | CA $/lb | CO $/lb |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in panel %}| {{ r.ticker }} | {{ r.start_year }}-{{ (r.end_year|string)[2:] }} | {{ r.sector_cpi_label }} | {{ "%+.1f"|format(r.plastic_wt_chg_pct) }}% | {{ "%+.1f"|format(r.nominal_rev_chg_pct) }}% | {{ "%+.1f"|format(r.nominal_kg_per_1k_chg_pct) }}% | {{ "%+.1f"|format(r.real_cpiu_kg_per_1k_chg_pct) }}% | {{ "%+.1f"|format(r.real_sector_kg_per_1k_chg_pct) }}%{% if r.decoupling_sign_flipped_by_sector_cpi %}*{% endif %} | {% if r.mda_unit_case_intensity_chg_pct is not none %}{{ "%+.1f"|format(r.mda_unit_case_intensity_chg_pct) }}%*{% elif r.mda_org_vol_intensity_chg_pct is not none %}{{ "%+.1f"|format(r.mda_org_vol_intensity_chg_pct) }}%{% if r.mda_org_vol_intensity_chg_pct > 0 %}*{% endif %}{% else %}n/r{% endif %} | {{ "%.1f"|format(r.latest_virgin_t_per_1m_op_inc) if r.latest_virgin_t_per_1m_op_inc is not none else "-" }} | ${{ "%.2f"|format(r.ca_2027_rate_per_lb) }} | ${{ "%.2f"|format(r.co_2027_rate_per_lb) }} |
{% endfor %}

## 5. Capital-Adjusted & Tangible Profitability and MRF Spot-Price Exposure

**Table 4. FY2025 Capital-Adjusted & Tangible Value-Chain Profitability Across 26 SEC Filers**

| Value-Chain Tier | n | Rev ($B) | EBIT % | EBITDA % | CapEx % | GW+Int%A | ROIC % | ROTIC % | EBIT/PPE | EBIT/Ast |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for m in margins %}| {{ m.layer }} | {{ m.company_count }} | ${{ "%.1f"|format(m.revenue_usd_b) }} | {{ "%.2f"|format(m.median_op_margin_pct) }}% | {{ "%.2f"|format(m.median_ebitda_margin_pct) }}% | {{ "%.2f"|format(m.median_capex_pct_rev) }}% | {{ "%.1f"|format(m.median_gw_intangibles_pct_assets) }}% | {{ "%.2f"|format(m.median_roic_pct) }}% | {{ "%.2f"|format(m.median_rotic_pct) }}%{% if m.rotic_valid_count < m.company_count %}a{% endif %} | {{ "%.1f"|format(m.median_ebit_net_ppe_pct) }}% | {{ "%.2f"|format(m.median_roa_ebit_pct) }}% |
{% endfor %}

Stripping Goodwill and Intangibles widens Big-3 landfills' return advantage over converters from +{{ "%.1f"|format(roic_big3_vs_conv_pct) }}% on ROIC ({{ "%.2f"|format(big3_m.median_roic_pct) }}% vs. {{ "%.2f"|format(conv_m.median_roic_pct) }}%) to +{{ "%.1f"|format(rotic_big3_vs_conv_pct) }}% on Tangible ROIC ({{ "%.2f"|format(big3_m.median_rotic_pct) }}% vs. {{ "%.2f"|format(conv_m.median_rotic_pct) }}%), because historical waste consolidation left Big-3 with {{ "%.1f"|format(big3_m.median_gw_intangibles_pct_assets) }}% median goodwill and intangibles vs. {{ "%.1f"|format(conv_m.median_gw_intangibles_pct_assets) }}% for converters. Across {{ mrf_corr.quarter_count }} reported NERC quarters (NERC, 2020-2025), net MRF resale tracks Wastepaper PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}; ex-gap n = {{ mrf_corr.diff_pair_count_ex_2023_gap }} unscaled r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}; per-quarter normalized r = {{ "%.4f"|format(mrf_corr.r_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}, p = {{ "%.4f"|format(mrf_corr.p_diff_norm_mrf_net_vs_wastepaper_wpu0912) }}; strictly adjacent n = {{ mrf_corr.diff_pair_count_strictly_adjacent }}, r = {{ "%.4f"|format(mrf_corr.r_diff_adj_mrf_net_vs_wastepaper_wpu0912) }}) and fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/t in {{ mrf_latest.quarter }} against NERC's flat Q2 2024 ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/t sorting benchmark.

![Figure 3. Capital-Adjusted FY2025 Profitability and Quarterly MRF Net Bale Value](fig3_margins_and_mrf.png)

## 6. Climate Externalities, Scope 2 Limits, and Food-Waste Counterfactuals

Removing 71 zero-emission EPA sites isolates {{ up.active_facility_count }} active plants ({{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT Scope 1 CO2e, ${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B at 2.0%, GDP-deflated 2025 USD). Because EPA GHGRP captures Scope 1 direct emissions only and excludes Scope 2 purchased grid electricity in downstream molding/extrusion, the {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x resin multiple applies strictly to direct combustion. Moreover, Heller, Selke, and Keoleian (2019) demonstrate that shifting high-barrier food packaging away from multi-layer plastics can raise spoilage methane if shelf-life protection drops.

**Table 5. Entity-Matched Unpriced Climate Externalities (2025 USD via GDP Deflator)**

| System Layer & Boundary | Physical Burden | 2.5% Rate | 2.0% Central | 1.5% Rate | Matched EBIT |
|---|---|---:|---:|---:|---|
| Matched Converter Plants ({{ up.matched_converter_facility_count }} sites) | {{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT Scope 1 CO2e | ${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['2.5%'].usd_2025 / 1000.0) }}B | ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B | ${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['1.5%'].usd_2025 / 1000.0) }}B | ${{ "%.2f"|format(up.converter_op_income_usd_b) }}B ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}%) |
| All Active U.S. Chain Plants ({{ up.active_facility_count }} sites) | {{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT Scope 1 CO2e | ${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['2.5%']) }}B | ${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B | ${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['1.5%']) }}B | Industry scope |
| U.S. Municipal Landfills (1,333 sites) | {{ "%.3f"|format(lf.physical_ch4_mmt) }} MMT CH4 + {{ "%.2f"|format(lf.fossil_co2_mmt) }} MMT CO2 | ${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['2.5%']) }}B | ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B | ${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['1.5%']) }}B | Big-3: ${{ "%.2f"|format(lf.big3_waste_op_income_usd_b) }}B |
| NREL All Post-Consumer Plastics | ${{ "%.1f"|format(muni.nrel_lost_plastic_value_2019_usd_b) }}B scrap (2019); ${{ "%.2f"|format(muni.municipal_plastic_tipping_2024_usd_b) }}B gate (2024) | - | - | - | 10 CPGs: ${{ "%.1f"|format(muni.cpg_op_income_usd_b) }}B |

![Figure 4. Share of Curbside Landfill Mass vs. Missed WARM v16 Carbon Savings](fig4_carbon_leverage.png)

## 7. Statutory Policy Mechanisms: DRS, Tinbergen's Rule, and 2027 CAA Fees

Bottle bills reach {{ "%.0f"|format(pol_dep.on_deposit_avg_pct) }}% capture vs. {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% baseline ({{ "%.2f"|format(pol_dep.capture_multiple) }}x; CRI, 2025), averaging {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% in OR and MI at 10c; Michigan's 1978 10c deposit lost {{ "%.1f"|format(mi_erosion.real_erosion_pct|abs) }}% of its real value (requiring ${{ "%.2f"|format(mi_erosion.equivalent_2025_usd) }} in 2025 USD). Across CAA's 226 published categories (CAA 2026a-d), Tinbergen's (1952) Rule explains why MRF cost-recovery pricing on unrecyclable PLA ($0.37-$0.53 CA, $0.44-$0.56 OR Final) diverges from WARM manufacturing carbon multiples (0.86x to 6.51x across polymers; 1.40x-3.08x on PLA in OR and 6.51x on EPS in CO). Section 7.3 models inbound empty-nesting freight legs ($3.25/mi) across baseline cartons and CO/OR foodserviceware boundaries ($0.35-$0.43/lb).

![Figure 5. 2025 U.S. Beverage Container Redemption Rates by Deposit Value](fig5_deposit_return.png)

**Table 6. Official 2027 CAA Statutory Producer Fee Matrix Across 11 Canonical Packaging Formats ($/lb)**

| Canonical Packaging Format | Verbatim Boundary | CA Base | CA All-In | CO Final | OR Base | OR Final | WA Early |
|---|---|---:|---:|---:|---:|---:|---:|
{% for r in caa.cross_state_canonical_formats %}| {{ r.format }} | {{ r.archetype_note }} | {{ fmt_rate(r.ca_2027_base) }} | {{ fmt_rate(r.ca_2027_all_in) }} | {{ fmt_rate(r.co_2027_final) }} | {{ fmt_rate(r.or_2027_base) }} | {{ fmt_rate(r.or_2027_final) }} | ${{ "%.3f"|format(r.wa_2027_early) }} |
{% endfor %}

![Figure 6. Cross-State Statutory 2027 EPR Fee Rates Across Selected Formats](fig6_epr_polymer_rates.png)

**Table 7. 2027 CAA Polymer Rates Relative to NREL Bale Values and 2025-USD Carbon Damages**

| Polymer | NREL LF (kt) | Scrap ($/MT) | Mfg C ($/st) | CA $/lb | CA C-X | CO $/lb | CO Scrap-X | CO C-X | OR Fin | OR Fin C-X | OR Base | OR Base C-X |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in polymer_table_rows %}| {{ r.polymer }} | {{ "{:,}".format(r.nrel_kt) if r.nrel_kt else "-" }} | {{ "${:.0f}".format(r.bale_mid) if r.bale_mid else "None" }} | {{ "${:.0f}".format(r.cval_st) if r.cval_st else "None" }} | ${{ "%.2f"|format(r.ca_rate) }} | {{ "%.2f"|format(r.ca_cx) ~ "x" if r.ca_cx is not none else "-" }} | ${{ "%.2f"|format(r.co_rate) }} | {{ "%.1f"|format(r.co_bx) ~ "x" if r.co_bx is not none else "-" }} | {{ "%.2f"|format(r.co_cx) ~ "x" if r.co_cx is not none else "-" }} | {{ fmt_rate(r.or_fin_rate) }} | {{ "%.2f"|format(r.or_fin_cx) ~ "x" if r.or_fin_cx is not none else "-" }} | ${{ "%.2f"|format(r.or_base_rate) }} | {{ "%.2f"|format(r.or_base_cx) ~ "x" if r.or_base_cx is not none else "-" }} |
{% endfor %}

**Table 8. Stylized Landed TCO Parameters & 600-Mile Inbound Substitution Outcomes ($/1k Units)**

| Swap Scenario | Stylized Inputs | CA Sav. | CO Sav. | OR Fin Sav. | Breakeven (CO / OR) | CO2e |
|---|---|---:|---:|---:|---|---:|
| EPS Shipper -> Nestable Fiber | ${{ "%.2f"|format(tco_param_rows[0].inc_bom) }}->${{ "%.2f"|format(tco_param_rows[0].alt_bom) }}, 48->216/plt | +${{ "{:,.0f}".format(swap_rows[0].savings_1k) }} | +${{ "{:,.0f}".format(swap_rows[1].savings_1k) }} | +${{ "{:,.0f}".format(swap_rows[2].savings_1k) }} | 0 mi / 0 mi | -{{ "%.1f"|format(swap_rows[0].co2_red_pct) }}% |
| Cold-chain stress (+0.40, 160/plt) | $2.40->$3.25, 700g | +${{ "{:,.0f}".format(cold_stress.ca.savings_1k) }} | +${{ "{:,.0f}".format(cold_stress.co.savings_1k) }} | +${{ "{:,.0f}".format(cold_stress.or.savings_1k) }} | 0 mi (CA {{ "%.0f"|format(cold_stress.ca.breakeven_mi) }} mi) | - |
| PP #5 Tub -> Fiber Tub (carton rate) | ${{ "%.2f"|format(tco_param_rows[1].inc_bom) }}->${{ "%.2f"|format(tco_param_rows[1].alt_bom) }}, 1800->2400/plt | +${{ "%.2f"|format(swap_rows[3].savings_1k) }} | {{ ("+$" if swap_rows[4].savings_1k >= 0 else "-$") ~ "%.2f"|format(swap_rows[4].savings_1k|abs) }} | {{ ("+$" if swap_rows[5].savings_1k >= 0 else "-$") ~ "%.2f"|format(swap_rows[5].savings_1k|abs) }} | {{ swap_rows[4].breakeven }} / {{ swap_rows[5].breakeven }} | -{{ "%.1f"|format(swap_rows[3].co2_red_pct) }}% |
| Foodserviceware class ($0.35 CO / $0.43 OR) | Same spec under serviceware | +${{ "%.2f"|format(swap_rows[3].savings_1k) }} | -${{ "%.2f"|format(fsw_tub.co.savings_1k|abs) }} | -${{ "%.2f"|format(fsw_tub.or.savings_1k|abs) }} | {{ "{:,.0f}".format(fsw_tub.co.breakeven_mi) }} mi / {{ "{:,.0f}".format(fsw_tub.or.breakeven_mi) }} mi | - |
| Flint Glass -> Aluminum Can | ${{ "%.2f"|format(tco_param_rows[2].inc_bom) }}->${{ "%.2f"|format(tco_param_rows[2].alt_bom) }}, 1200->6400/plt | +${{ "%.0f"|format(swap_rows[6].savings_1k) }} | +${{ "%.0f"|format(swap_rows[7].savings_1k) }} | +${{ "%.0f"|format(swap_rows[8].savings_1k) }} | 0 mi / 0 mi | -{{ "%.1f"|format(swap_rows[6].co2_red_pct) }}% |

## 8. Policy Architecture, Market Incidence, and Identification Boundaries

Resolving split packaging incentives under Tinbergen's Rule requires combining CPI-indexed 10-cent deposit systems, operational MRF fee-for-service EPR allocations (CO 92c/$1, OR 88c/$1), and separate upstream carbon/resin instruments prioritizing high-leverage aluminum ({{ "%.2f"|format(pig.stream_carbon_leverage[0].carbon_to_mass_leverage) }}x) while preserving barrier food protection. For PP #5 Tub -> Fiber Tub, CA saves +${{ "%.2f"|format(pp_ca_origin_save) }}/1k at origin (+${{ "%.2f"|format(swap_rows[3].savings_1k) }}/1k at 600 mi), while CO/OR foodserviceware pricing shifts breakeven past {{ "{:,.0f}".format(fsw_tub.or.breakeven_mi) }}-{{ "{:,.0f}".format(fsw_tub.co.breakeven_mi) }} mi. **Table 9** documents scope boundaries covering C&P vs. NREL denominators, FX/refranchising revenue translation, Scope 2 omissions, 2018 EPA SMM truncation, sparse NERC differences, and stylized TCO presets.

## References

- Brooks, Amy L., Shunli Wang, and Jenna R. Jambeck. 2018. "The Chinese Import Ban and Its Impact on Global Plastic Waste Trade." Science Advances 4 (6): eaat0131.
- Bureau of Labor Statistics (BLS). 2026. Producer Price Index and Consumer Price Index Public API v1 (WPU066, WPU0912, WPU091503, WPU0561, CUUR0000SA0, CUUR0000SAF11, CUUR0000SEFV, CUUR0000SACL1E, CUUR0000SEGB, 1978-2025). https://www.bls.gov/data/
- Calcott, Paul, and Margaret Walls. 2000. "Can Downstream Waste Disposal Policies Encourage Upstream 'Design for Environment'?" American Economic Review 90 (2): 233-237.
- Calcott, Paul, and Margaret Walls. 2005. "Waste, Recycling, and 'Design for Environment': Roles for Markets and Policy Instruments." Resource and Energy Economics 27 (4): 287-305.
- Circular Action Alliance (CAA). 2026a. California SB 54 Preliminary 2027 Producer Fee Schedule Scenarios (Low / Moderate / High). https://circularactionalliance.org/
- Circular Action Alliance (CAA). 2026b. Colorado HB 22-1355 Official Final 2027 Producer Dues Schedule. https://circularactionalliance.org/
- Circular Action Alliance (CAA). 2026c. Oregon SB 582 Official Final 2027 Base and Eco-Modulated Producer Fee Schedule. https://circularactionalliance.org/
- Circular Action Alliance (CAA). 2026d. Washington SB 5284 Early Conceptual 2027 Producer Fee Estimates. https://circularactionalliance.org/
- Container Recycling Institute (CRI). 2025. Bottle Bill Resource Guide: State Beverage Container Redemption Audits (2023-2025). https://www.container-recycling.org/
- Ellen MacArthur Foundation (EMF). 2026. The Global Commitment 2026 Progress Report Data Sheet. https://gc-data.emf.org/
- Environmental Research & Education Foundation (EREF). 2024. Analysis of MSW Landfill Tipping Fees (2018-2024). https://erefdn.org/analyzing-msw-landfill-tipping-fees/
- Federal Reserve Board. 2026. Nominal Broad U.S. Dollar Index (DTWEXBGS, 2019-2025). FRED, Federal Reserve Bank of St. Louis. https://fred.stlouisfed.org/series/DTWEXBGS
- Fullerton, Don, and Thomas C. Kinnaman. 1995. "Garbage, Recycling, and Illicit Burning or Dumping." Journal of Environmental Economics and Management 29 (1): 78-91.
- Fullerton, Don, and Thomas C. Kinnaman. 1996. "Household Responses to Pricing Garbage by the Bag." American Economic Review 86 (4): 971-984.
- Fullerton, Don, and Ann Wolverton. 2000. "Two Generalizations of a Deposit-Refund System." American Economic Review 90 (2): 238-242.
- Heller, Martin C., Susan E. M. Selke, and Gregory A. Keoleian. 2019. "Mapping the Influence of Food Waste in Food Packaging Environmental Performance Assessments." Journal of Industrial Ecology 23 (2): 480-495.
- Kinnaman, Thomas C. 2006. "Policy Watch: Examining the Justification for Residential Recycling." Journal of Economic Perspectives 20 (4): 219-232.
- Kinnaman, Thomas C., Takayoshi Shinkuma, and Masashi Yamamoto. 2014. "The Socially Optimal Recycling Rate: Evidence from Japan." Journal of Environmental Economics and Management 68 (1): 54-70.
- Kronmal, Richard A. 1993. "Spurious Correlation and the Fallacy of the Ratio Standard Revisited." Journal of the Royal Statistical Society Series A 156 (3): 379-392.
- Milbrandt, Anelia, Kamyria Coney, Alex Badgett, and Gregg T. Beckham. 2022. "Quantification and Evaluation of Plastic Waste in the United States." Resources, Conservation and Recycling 183: 106363.
- Northeast Recycling Council (NERC). 2020-2025. Blended Value of a Ton of Recyclables Reports (Quarterly Series). https://nerc.org/news-and-updates/press-releases
- Our World in Data (OWID). 2025. CO2 and Greenhouse Gas Emissions Dataset (Territorial and Consumption CO2, 1960-2024). https://ourworldindata.org/co2-emissions
- Palmer, Karen, Hilary Sigman, and Margaret Walls. 1997. "The Cost of Reducing Municipal Solid Waste." Journal of Environmental Economics and Management 33 (2): 128-150.
- Palmer, Karen, and Margaret Walls. 1997. "Optimal Policies for Solid Waste Disposal: Taxes, Subsidies, and Standards." Journal of Public Economics 65 (2): 193-205.
- The Recycling Partnership (TRP). 2024. State of Recycling: Present and Future of Residential Recycling in the U.S. https://recyclingpartnership.org/residential-recycling-report/
- Tinbergen, Jan. 1952. On the Theory of Economic Policy. Amsterdam: North-Holland Publishing Company.
- U.S. Census Bureau. 2025. Annual Estimates of the Resident Population (NST-EST2024-ALLDATA).
- U.S. Environmental Protection Agency (EPA). 2020. Advancing Sustainable Materials Management: 2018 Fact Sheet & Containers and Packaging Data Tables. Washington, D.C.
- U.S. Environmental Protection Agency (EPA). 2023a. Report on the Social Cost of Greenhouse Gases: Estimates Incorporating Recent Scientific Advances. Washington, D.C.
- U.S. Environmental Protection Agency (EPA). 2023b. Waste Reduction Model (WARM) Version 16 Documentation. Washington, D.C.
- U.S. Environmental Protection Agency (EPA). 2024. Greenhouse Gas Reporting Program (GHGRP) Envirofacts API. Washington, D.C.
- U.S. Securities and Exchange Commission (SEC). 2026. EDGAR XBRL CompanyFacts API and Form 10-K / Form 20-F Filings (FY2019-FY2025). Washington, D.C.
- Walls, Margaret, and Karen Palmer. 2001. "Upstream Pollution, Downstream Waste Disposal, and the Design of Comprehensive Environmental Policies." Journal of Environmental Economics and Management 41 (1): 94-108.
- World Bank. 2025. World Development Indicators API (NY.GDP.MKTP.KD, NE.CON.PRVT.KD, SP.POP.TOTL, NY.GDP.DEFL.ZS, 1960-2025). https://data.worldbank.org/
"""


def _assert_hygiene(text: str, label: str) -> None:
    if "\u2014" in text:
        raise AssertionError(f"Em dash (\\u2014) found in {label}")
    m = BRAND_GUARD_RE.search(text)
    if m:
        raise AssertionError(f"Blocked brand reference '{m.group(0)}' found in {label}")


def _rasterize_svgs_for_docx(svgs: Dict[str, str], tmp_dir: Path) -> None:
    for name, svg in svgs.items():
        m = re.search(r'viewBox="0 0 (\d+) (\d+)"', svg)
        vw, vh = (int(m.group(1)), int(m.group(2))) if m else (720, 320)
        fixed_svg = svg.replace('width="100%"', f'width="{vw}" height="{vh}"')
        svg_doc = pymupdf.open(stream=fixed_svg.encode("utf-8"), filetype="svg")
        pdf_bytes = svg_doc.convert_to_pdf()
        pdf_doc = pymupdf.open("pdf", pdf_bytes)
        pix = pdf_doc[0].get_pixmap(dpi=220)
        pix.save(str(tmp_dir / f"{name}.png"))
        pdf_doc.close()
        svg_doc.close()


def build_all() -> Dict[str, Any]:
    if not CHROME_EXE.exists():
        raise FileNotFoundError(f"Chrome executable not found: {CHROME_EXE}")
    if not PANDOC_EXE.exists():
        raise FileNotFoundError(f"Pandoc executable not found: {PANDOC_EXE}")

    PAPER_DIR.mkdir(parents=True, exist_ok=True)
    WEB_PAPER_DIR.mkdir(parents=True, exist_ok=True)

    ctx = build_context()
    env = Environment(loader=BaseLoader())

    html_out = env.from_string(HTML_TEMPLATE).render(**ctx)
    _assert_hygiene(html_out, "working_paper.html")
    html_path = PAPER_DIR / "working_paper.html"
    html_path.write_text(html_out, encoding="utf-8")

    pdf_path = PAPER_DIR / PDF_NAME
    chrome_cmd = [
        str(CHROME_EXE),
        "--headless=new",
        "--disable-gpu",
        "--no-pdf-header-footer",
        f"--print-to-pdf={pdf_path}",
        html_path.resolve().as_uri(),
    ]
    subprocess.run(chrome_cmd, check=True)

    pdf_doc = pymupdf.open(str(pdf_path))
    pdf_text = "\n".join(page.get_text("text") for page in pdf_doc)
    page_count = len(pdf_doc)
    pdf_doc.close()
    _assert_hygiene(pdf_text, PDF_NAME)

    tmp_dir = PAPER_DIR / ".build_tmp"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    try:
        _rasterize_svgs_for_docx(ctx["svgs"], tmp_dir)
        md_out = env.from_string(MD_TEMPLATE).render(**ctx)
        _assert_hygiene(md_out, "working_paper.md")
        md_path = tmp_dir / "working_paper.md"
        md_path.write_text(md_out, encoding="utf-8")
        docx_path = PAPER_DIR / DOCX_NAME
        subprocess.run(
            [
                str(PANDOC_EXE),
                str(md_path),
                "-o",
                str(docx_path),
                f"--resource-path={tmp_dir}",
            ],
            check=True,
        )
    finally:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir)

    web_pdf_path = WEB_PAPER_DIR / PDF_NAME
    shutil.copy2(pdf_path, web_pdf_path)

    return {
        "html": str(html_path),
        "pdf": str(pdf_path),
        "docx": str(docx_path),
        "web_pdf": str(web_pdf_path),
        "pdf_pages": page_count,
        "pdf_bytes": pdf_path.stat().st_size,
        "docx_bytes": docx_path.stat().st_size,
    }


if __name__ == "__main__":
    summary = build_all()
    print(json.dumps(summary, indent=2))
