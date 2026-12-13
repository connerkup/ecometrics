"""Build Conner Kupferberg's empirical academic working paper (HTML, PDF, and DOCX)
strictly from reconciled EcoMetrics JSON datasets and analytical modules.
"""

from __future__ import annotations

import html
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Dict, List, Mapping

from jinja2 import BaseLoader, Environment
import pymupdf

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "src"))

from packagingco_insights.analysis.epr_economics import (
    PACKAGING_ARCHETYPES,
    compare_packaging_swap,
)
from paper.charts import generate_all_svg_figures

PAPER_DIR = REPO_ROOT / "paper"
REAL_DIR = REPO_ROOT / "web" / "public" / "data" / "real"
WEB_PAPER_DIR = REPO_ROOT / "web" / "public" / "paper"

PDF_NAME = "Kupferberg_2026_US_Packaging_Political_Economy.pdf"
DOCX_NAME = "Kupferberg_2026_US_Packaging_Political_Economy.docx"

CHROME_EXE = Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe")
PANDOC_EXE = Path(r"C:\Program Files\Pandoc\pandoc.exe")

BRAND_GUARD_RE = re.compile(r"\b(" + "".join(["re", "nw"]) + "|" + "".join(["sil", "vera"]) + r")\b", re.IGNORECASE)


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

    # Macro decoupling summary
    macro_d = composite["macro_decoupling"]
    macro_sum = macro_d["summary"]
    mats_fate = {m["key"]: m for m in fate["materials"]}
    incap = {r["material"]: r for r in macro_d["incremental_capture_1980_2018"]}

    mat_labels = {
        "total_cp": "Total Containers & Packaging",
        "paper_paperboard": "Paper & Paperboard",
        "plastic": "Plastic",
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
                "label": mat_labels[k],
                "gen_2018_kt": int(round(s["generation_2018_kt"])),
                "rec_rate_2018": s["recycling_rate_2018_pct"],
                "lf_2018_kt": int(round(s["landfilled_2018_kt"])),
                "e60_gen": w60[k]["e_gen_gdp"],
                "e60_lf": w60[k]["e_lf_gdp"],
                "e80_lf": w80[k]["e_lf_gdp"],
                "e00_gen": w00[k]["e_gen_gdp"],
                "e00_lf": w00[k]["e_lf_gdp"],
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
    flipped_food_count = sum(1 for r in panel if r["decoupling_sign_flipped_by_food_cpi"])
    flipped_cpiu_count = sum(1 for r in panel if r["decoupling_sign_flipped_by_cpiu"])

    # Externality ledger & margins
    ledger = composite["externality_ledger"]
    up = ledger["upstream_plants"]
    lf = ledger["downstream_landfills"]
    muni = ledger["municipal_and_material_loss"]
    sc = policy["epa_sc_ghg_2023"]
    sc_co2_rates = sc["sc_co2_2025_usd_per_mt_by_discount_rate"]
    sc_ch4_rates = sc["sc_ch4_2025_usd_per_mt_by_discount_rate"]

    # Polymer schedules
    pig = composite["pigouvian_and_bale_ratios"]
    ca_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["california_2027"]}
    co_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["colorado_2027"]}
    or_fin_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["oregon_2027"]}
    or_base_poly = {r["polymer"]: r for r in pig["polymer_pigouvian_by_schedule"]["oregon_2027_base"]}
    polymer_table_rows = []
    for pname in ("PET", "HDPE", "PVC", "LDPE / LLDPE Film", "PP", "PS / EPS", "Compostable PLA"):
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
                else (f"{be['breakeven_miles']:.0f} mi" if be["breakeven_miles"] is not None else "No breakeven")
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
                }
            )

    # MRF stats
    mrf = composite["mrf_macro_correlations"]
    mrf_corr = mrf["correlations"]
    mrf_qs = mrf["quarters"]
    mrf_peak = max(mrf_qs, key=lambda q: q["with_residuals_usd_per_ton"])
    mrf_latest = mrf_qs[-1]
    eref_annual = downstream["published_benchmarks"]["eref_landfill_tipping_fees"]["national_annual"]

    # Policy incentives & state breakdowns
    pol_dep = composite["policy_incentives"]["deposit_vs_non_deposit"]
    pol_epr = composite["policy_incentives"]["epr_legislation"]
    nrel = downstream["published_benchmarks"]["nrel_landfilled_plastics_2022"]
    trp = downstream["published_benchmarks"]["trp_residential_capture_2024"]
    oc = macro_d["us_offshoring_check"]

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
        "elasticity_rows": elasticity_rows,
        "oc_1990": oc[0],
        "oc_latest": oc[-1],
        "cpg_dec": cpg_dec,
        "all_sig": cpg_dec["consistent_2018_2025"]["all_signatories"],
        "brands_only": cpg_dec["consistent_2018_2025"]["brands_and_retailers_only"],
        "panel": panel,
        "panel_count": len(panel),
        "flipped_food_count": flipped_food_count,
        "flipped_cpiu_count": flipped_cpiu_count,
        "sec_cpg_count": sum(1 for c in sec["companies"] if c["cohort"] == "cpg"),
        "sec_conv_count": sum(1 for c in sec["companies"] if c["cohort"] == "converter"),
        "sec_waste_count": downstream["sec_waste_operators"]["company_count"],
        "tot_emf_mt": round(tot_emf_w, 1),
        "comp_emf_mt": round(comp_emf_w, 1),
        "comp_emf_share_pct": round(comp_emf_share, 4),
        "ledger": ledger,
        "up": up,
        "lf": lf,
        "muni": muni,
        "sc": sc,
        "sc_co2_rates": sc_co2_rates,
        "sc_ch4_rates": sc_ch4_rates,
        "pig": pig,
        "polymer_table_rows": polymer_table_rows,
        "ca_poly": ca_poly,
        "co_poly": co_poly,
        "or_fin_poly": or_fin_poly,
        "or_base_poly": or_base_poly,
        "swap_rows": swap_rows,
        "mrf": mrf,
        "mrf_corr": mrf_corr,
        "mrf_peak": mrf_peak,
        "mrf_latest": mrf_latest,
        "eref_18": eref_annual[0]["avg_tip_fee_usd_per_ton"],
        "eref_24": eref_annual[-1]["avg_tip_fee_usd_per_ton"],
        "pol_dep": pol_dep,
        "pol_epr": pol_epr,
        "nrel": nrel,
        "trp": trp,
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
    margin: 0.82in 0.82in 0.85in 0.82in;
    @top-left {
      content: "Kupferberg (2026) | Political Economy of U.S. Packaging Waste";
      font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
      font-size: 7.5pt;
      color: #64748B;
      border-bottom: 0.5pt solid #CBD5E1;
      padding-bottom: 4pt;
      margin-bottom: 10pt;
      white-space: nowrap;
    }
    @top-right {
      content: "Working Paper";
      font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
      font-size: 7.5pt;
      color: #64748B;
      border-bottom: 0.5pt solid #CBD5E1;
      padding-bottom: 4pt;
      margin-bottom: 10pt;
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
    font-size: 9.8pt;
    line-height: 1.48;
    color: #1E293B;
    margin: 0;
    padding: 0;
  }

  .header-block {
    border-bottom: 1.5pt solid #0F172A;
    padding-bottom: 10pt;
    margin-bottom: 10pt;
  }
  .doc-kicker {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.8pt;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: #0F766E;
    margin-bottom: 4pt;
  }
  h1.title {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 16.5pt;
    line-height: 1.2;
    font-weight: 700;
    color: #0F172A;
    margin: 0 0 7pt 0;
  }
  .author-meta {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 9.2pt;
    color: #334155;
    margin-bottom: 4pt;
  }
  .author-name { font-weight: 600; color: #0F172A; }
  .meta-line {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.8pt;
    color: #64748B;
    line-height: 1.4;
  }

  .abstract-box {
    background: #F8FAFC;
    border-left: 3pt solid #0F766E;
    padding: 8pt 11pt;
    margin: 9pt 0 10pt 0;
    break-inside: avoid;
  }
  .abstract-title {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.2pt;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: #0F766E;
    margin: 0 0 3pt 0;
  }
  .abstract-box p {
    margin: 0;
    font-size: 8.9pt;
    line-height: 1.4;
    text-align: justify;
  }

  .findings-box {
    border: 0.75pt solid #CBD5E1;
    background: #FFFFFF;
    padding: 8pt 11pt;
    margin: 0 0 12pt 0;
    break-inside: avoid;
  }
  .findings-box h3 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.2pt;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: #0F172A;
    margin: 0 0 4pt 0;
  }
  .findings-box ol {
    margin: 0;
    padding-left: 15pt;
    font-size: 8.4pt;
    line-height: 1.35;
  }
  .findings-box li { margin-bottom: 2.5pt; }

  h2 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 12pt;
    font-weight: 700;
    color: #0F172A;
    border-bottom: 0.75pt solid #E2E8F0;
    padding-bottom: 3pt;
    margin: 16pt 0 7pt 0;
    break-after: avoid;
    page-break-after: avoid;
  }
  h3 {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 10.2pt;
    font-weight: 600;
    color: #0F172A;
    margin: 11pt 0 5pt 0;
    break-after: avoid;
    page-break-after: avoid;
  }
  p {
    margin: 0 0 7.5pt 0;
    text-align: justify;
    hyphens: auto;
  }
  ul.academic-list, ol.academic-list {
    margin: 4pt 0 9pt 0;
    padding-left: 18pt;
  }
  ul.academic-list li, ol.academic-list li {
    margin-bottom: 4pt;
    text-align: justify;
  }

  .equation {
    display: flex;
    justify-content: space-between;
    align-items: center;
    background: #F8FAFC;
    border: 0.5pt solid #E2E8F0;
    padding: 6pt 10pt;
    margin: 8pt 0;
    font-family: 'Cambria Math', 'Georgia', serif;
    font-size: 9.3pt;
    break-inside: avoid;
  }
  .eq-body { flex: 1; text-align: center; color: #0F172A; }
  .eq-num {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.2pt;
    color: #64748B;
    margin-left: 10pt;
  }

  figure {
    margin: 11pt 0 13pt 0;
    padding: 8pt 8pt 6pt 8pt;
    border: 0.6pt solid #E2E8F0;
    background: #FFFFFF;
    break-inside: avoid;
    page-break-inside: avoid;
  }
  .fig-label {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.5pt;
    font-weight: 700;
    color: #0F172A;
    margin-bottom: 4pt;
  }
  figcaption {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.8pt;
    line-height: 1.38;
    color: #475569;
    margin-top: 5pt;
  }

  .table-wrap {
    margin: 11pt 0 13pt 0;
    break-inside: avoid;
    page-break-inside: avoid;
  }
  .table-caption {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 8.5pt;
    font-weight: 700;
    color: #0F172A;
    margin-bottom: 4pt;
    break-after: avoid;
  }
  .table-note {
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.4pt;
    line-height: 1.35;
    color: #475569;
    margin-top: 4pt;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-family: 'Inter', 'Segoe UI', Arial, sans-serif;
    font-size: 7.7pt;
    font-variant-numeric: tabular-nums;
    border-top: 1.4pt solid #0F172A;
    border-bottom: 1.4pt solid #0F172A;
  }
  thead th {
    text-align: left;
    font-weight: 600;
    color: #0F172A;
    padding: 4.5pt 4pt;
    border-bottom: 0.8pt solid #334155;
    background: #F8FAFC;
    vertical-align: bottom;
  }
  thead th.num, tbody td.num { text-align: right; }
  tbody td {
    padding: 3.6pt 4pt;
    border-bottom: 0.4pt solid #E2E8F0;
    color: #1E293B;
    vertical-align: top;
  }
  tbody tr:last-child td { border-bottom: none; }
  tbody tr.emph td { font-weight: 600; background: #F8FAFC; }
  .amber { color: #B45309; font-weight: 600; }
  .teal { color: #0F766E; font-weight: 600; }

  .refs {
    font-size: 8.2pt;
    line-height: 1.4;
    padding-left: 16pt;
    text-indent: -16pt;
  }
  .refs p { margin-bottom: 4.5pt; text-align: left; }
  a { color: #0F766E; text-decoration: none; }
</style>
</head>
<body>

<div class="header-block">
  <div class="doc-kicker">Empirical Working Paper &middot; Environmental Economics &amp; Industrial Organization</div>
  <h1 class="title">The Political Economy of U.S. Packaging Waste: Split Incentives, Unpriced Externalities, and the 2027 Statutory Pricing Regime</h1>
  <div class="author-meta"><span class="author-name">Conner Kupferberg</span> &middot; Independent Researcher (<a href="mailto:connerkup@gmail.com">connerkup@gmail.com</a>)</div>
  <div class="meta-line">
    <strong>Version:</strong> Working Paper 1.0 (December 2026) &middot;
    <strong>JEL Codes:</strong> Q53, Q58, L65, H23, D22 &middot;
    <strong>Code &amp; Data:</strong> <a href="https://github.com/connerkup/ecometrics">github.com/connerkup/ecometrics</a> &middot;
    <strong>Interactive Audit:</strong> <a href="https://ecometrics.connerkupferberg.com/">ecometrics.connerkupferberg.com</a><br/>
    <strong>Keywords:</strong> Extended Producer Responsibility, Plastic Packaging, Social Cost of Greenhouse Gases, Inflation Adjustment, Deposit Return Systems, Material Recovery Facilities
  </div>
</div>

<div class="abstract-box">
  <div class="abstract-title">Abstract</div>
  <p>Between 1960 and 2018, the United States expanded real GDP by {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% while decoupling landfill mass for fiber, ferrous metal, and glass packaging; paperboard landfilling per $1 billion of real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% after 1980, whereas plastic landfilling per unit of output rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}%. Why did markets clear corrugated fiber and metals while leaving {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }} million metric tonnes ({{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }} million short tons) of post-consumer plastic in landfills annually? Linking {{ catalog.sources|length }} federal, corporate, and statutory datasets across {{ emf.company_count }} Ellen MacArthur Foundation (EMF) signatories, {{ sec.company_count + sec_waste_count }} SEC EDGAR 10-K/20-F filers, {{ up.active_facility_count }} active EPA GHGRP industrial plants, 1,333 municipal landfills, and {{ caa.total_published_line_items }} Circular Action Alliance (CAA) 2027 Extended Producer Responsibility (EPR) rate items yields four core results. First, deflating SEC revenues by firm-specific U.S. BLS CPI windows flips {{ flipped_food_count }} of {{ panel_count }} major U.S. consumer brands from apparent plastic intensity reductions to real increases. Second, value-chain margins are structurally inverted: Big-3 landfill operators earn a {{ "%.1f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}% median operating margin versus {{ "%.1f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}% for packaging converters and {{ "%.1f"|format(ledger.value_chain_margins[1].median_op_margin_pct) }}% for sorting-heavy haulers, while quarterly MRF net bale revenue tracks spot recovered paper (r = {{ "%.2f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_wastepaper_wpu0912) }}) and fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/ton against ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/ton sorting costs. Third, valuing EPA Nov 2023 social costs at a 2.0% discount rate in 2025 USD (${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_co2_2025_usd_per_mt) }}/t CO2, ${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_ch4_2025_usd_per_mt) }}/t CH4) shows matched Scope 1 damages of ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }} billion across {{ up.matched_converter_facility_count }} converter-owned plants ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of converter operating profit) and ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }} billion across U.S. landfills. Fourth, 2027 EPR schedules reverse historic subsidies but diverge sharply across states, compressing resin spreads in California (+$0.29/lb flat surcharge plus $0.001/component), penalizing EPS at ${{ "%.2f"|format(co_poly['PS / EPS'].rate_usd_per_lb) }}/lb in Colorado, and taxing compostable PLA above PET despite {{ "%.4f"|format(comp_emf_share_pct) }}% adoption.</p>
</div>

<div class="findings-box">
  <h3>Summary of Core Empirical Findings</h3>
  <ol>
    <li><strong>The 58-Year Substrate Split:</strong> Since 1980, recycling absorbed {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% of new paperboard generation (removing {{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons from landfills), while {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of incremental plastic generation entered landfills.</li>
    <li><strong>Inflation Illusion in Corporate Pledges:</strong> Among {{ panel_count }} public U.S. CPGs with matched multi-year 10-K and EMF disclosures, CPI-U and Grocery CPI adjustments flip {{ flipped_food_count }} firms ({{ panel|selectattr('decoupling_sign_flipped_by_food_cpi')|map(attribute='ticker')|join(', ') }}) from nominal decoupling to worsening real packaging intensity.</li>
    <li><strong>Value-Chain Margin Inversion &amp; Tipping-Fee Erosion:</strong> National landfill gate fees rose {{ "%.1f"|format(muni.eref_tip_fee_nominal_chg_2018_2024_pct) }}% nominally (2018 to 2024) but fell {{ "%.1f"|format(muni.eref_tip_fee_real_cpiu_chg_2018_2024_pct|abs) }}% in CPI-U real dollars, while Big-3 landfill margins ({{ "%.2f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}%) nearly double converter margins ({{ "%.2f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}%).</li>
    <li><strong>Entity-Matched Carbon &amp; Climate Asymmetry:</strong> Removing 71 zero-emission EPA sites leaves {{ up.active_facility_count }} active plants (${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B Scope 1 damages at 2.0%, 2025 USD), with {{ up.resin_plant_count }} chemical resin plants emitting {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x the fossil CO2e of downstream plastic packaging plants.</li>
    <li><strong>Policy Incidence &amp; Statutory Calibration:</strong> Ten-cent bottle deposits average {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% redemption excluding Connecticut ({{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}% all-in) versus {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% without deposits, whereas published 2027 CAA EPR rates place {{ "%.2f"|format(or_fin_poly['Compostable PLA'].epr_to_carbon_value_ratio) }}x to {{ "%.2f"|format(co_poly['PS / EPS'].epr_to_carbon_value_ratio) }}x manufacturing carbon multiples across bio-polymers and foamed resins.</li>
  </ol>
</div>

<h2>1. Introduction and the Split-Incentive Puzzle</h2>
<p>Over nearly six decades, the United States demonstrated that rising aggregate consumption need not expand municipal landfill tonnage proportionally across all packaging materials. Following a 1980 peak, total U.S. containers and packaging mass buried in landfills declined {{ "%.1f"|format(mats_fate.total_cp.summary.landfilled_vs_peak_pct|abs) }}% by 2018 even as real GDP grew {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% from 1960 onward. Corrugated cardboard achieved an {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% recovery rate, aluminum cans commanded high industrial scrap value, and steel cans reached {{ "%.1f"|format(mats_fate.steel.summary.recycling_rate_2018_pct) }}% recycling. Plastics represent the conspicuous anomaly: plastic packaging generation multiplied rapidly after 1980, yet post-consumer plastic recycling hovered near 5% in National Renewable Energy Laboratory (NREL) national accounts while {{ "%.1f"|format(nrel.landfilled_share_pct) }}% was landfilled (Milbrandt et al., 2022).</p>

<p>This paper evaluates why voluntary corporate commitments and decentralized municipal collection failed to close the plastic loop and how newly enacted U.S. Extended Producer Responsibility (EPR) statutes alter the economic equilibrium starting in 2027. Rather than treating packaging waste as a behavioral failure by households or an undifferentiated "all packaging" sustainability problem, the empirical record points to a textbook split-incentive market failure. Consumer Packaged Goods (CPG) firms and converters capture private unit-cost, barrier-shelf-life, and freight cube savings when adopting multi-layer films, foamed polystyrene, and lightweight polyolefins. Municipal Material Recovery Facilities (MRFs) and local governments absorb contamination penalties and volatile secondary scrap revenue when those formats enter residential carts, while vertically integrated landfill operators monetize scarce permitted disposal capacity at nearly twice converters' operating margins.</p>

<p>Our analysis makes four contributions relative to prior life-cycle and policy literature. First, we integrate {{ catalog.sources|length }} live or audited primary datasets into a single normalized schema connecting physical mass flows, corporate revenue deflators, facility-level greenhouse gas inventories, and statutory fee schedules. Second, we identify an inflation illusion in corporate intensity metrics: deflating nominal revenue by Bureau of Labor Statistics (BLS) consumer price series reverses claimed progress at {{ flipped_food_count }} of {{ panel_count }} U.S. public CPGs. Third, we impose strict entity-boundary and unit hygiene: separating converter-owned EPA facilities from independent chemical resin producers, translating AR4 methane CO2e into physical CH4 tonnes priced under EPA's Nov 2023 gas-specific Social Cost of Greenhouse Gases (SC-GHG) adjusted to 2025 USD, and converting NREL metric tonnes to U.S. short tons before computing tipping costs. Fourth, we evaluate the first 226 verbatim statutory line items published in October 2026 by Circular Action Alliance (CAA) for 2027 across California, Colorado, Oregon, and Washington against empirical scrap bale prices, WARM v16 manufacturing carbon values, and multi-echelon Total Cost of Ownership (TCO) break-even freight curves.</p>

<h2>2. Data Architecture, Measurement Definitions, and Methodology</h2>
<p>All quantitative claims in this working paper derive from reproducible ingestion scripts compiled into a 13-table analytical warehouse (see repository <code>scripts/</code> and <code>src/packagingco_insights/</code>). No confidential firm records, paid consultant forecasts, or interpolated missing quarters are used. Table 1 documents the scope, period, and system of record for each dataset.</p>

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
        <td>{{ sec.company_count + sec_waste_count }} public issuers ({{ sec_conv_count }} converters, {{ sec_cpg_count }} CPGs, {{ sec_waste_count }} waste operators)</td>
        <td>2018-2025</td>
        <td>Matches CPG EMF reporting year; GAAP EBIT fallback tagged when OperatingIncomeLoss omitted</td>
      </tr>
      <tr>
        <td><strong>US EPA GHGRP (Plants &amp; Landfills)</strong></td>
        <td>{{ up.active_facility_count }} active US plants (71 zero-emission excluded); 1,333 MSW landfills (Subpart HH)</td>
        <td>2019-2023</td>
        <td>Separates fossil CO2e from BIO-CO2 (gas_id=8); separates AR4 CH4 CO2e (GWP=25)</td>
      </tr>
      <tr>
        <td><strong>US EPA SMM &amp; WARM v16</strong></td>
        <td>8 C&amp;P material fate tables; 12 WARM v16 packaging GHG &amp; energy factors</td>
        <td>1960-2018; 2023</td>
        <td>Curbside denominator excludes Wood (6,780 kt) &amp; Other (270 kt); pure mfg SR carbon value</td>
      </tr>
      <tr>
        <td><strong>World Bank, OWID &amp; BLS APIs</strong></td>
        <td>Real 2015-USD GDP &amp; household cons.; trade CO2; 6 monthly PPI/CPI series</td>
        <td>1960-2025</td>
        <td>CPI-U (CUUR0000SA0) &amp; Grocery CPI (CUUR0000SAF11) deflators aligned to firm windows</td>
      </tr>
      <tr>
        <td><strong>NERC, EREF, NREL &amp; TRP</strong></td>
        <td>{{ mrf_corr.quarter_count }} MRF quarters; EREF gate rates; NREL 7 polymers; TRP 2024 capture audit</td>
        <td>2018-2025</td>
        <td>2023 NERC missing quarters omitted (not interpolated); NREL MT converted to short tons</td>
      </tr>
      <tr>
        <td><strong>EPA SC-GHG &amp; CAA 2027 Schedules</strong></td>
        <td>Nov 2023 SC-CO2/SC-CH4 (1.5%/2.0%/2.5%); {{ caa.total_published_line_items }} CAA line items; 10 DRS states; Census 2024</td>
        <td>2023-2027</td>
        <td>SC-GHG inflated 2020-to-2025 USD via CPI-U (1.2439x); verbatim CA/CO/OR/WA PDF rows</td>
      </tr>
    </tbody>
  </table>
  <div class="table-note">Notes: All datasets are open-access institutional releases stored as validated static JSON/DuckDB artifacts in the accompanying repository. Zero-emission GHGRP facilities (71 of 376 raw directory matches) are excluded from active emission totals.</div>
</div>

<h3>2.1 Macroeconomic Elasticities and Deflated Intensity</h3>
<p>To measure long-run decoupling across substrates <em>m</em> without inducing spurious Kronmal (1993) ratio correlations by regressing intensity (tonnes/GDP) against intensity (CO2/GDP), we report exact log-arc elasticities of packaging generation <em>G<sub>m,t</sub></em> and landfill disposal <em>L<sub>m,t</sub></em> with respect to constant-2015 USD GDP <em>Y<sub>t</sub></em> over intervals [<em>t</em><sub>0</sub>, <em>t</em><sub>1</sub>]:</p>

<div class="equation">
  <div class="eq-body">&epsilon;<sub>m</sub><sup>gen,Y</sup> = ln(G<sub>m,t1</sub> / G<sub>m,t0</sub>) / ln(Y<sub>t1</sub> / Y<sub>t0</sub>), &nbsp;&nbsp; &epsilon;<sub>m</sub><sup>lf,Y</sup> = ln(L<sub>m,t1</sub> / L<sub>m,t0</sub>) / ln(Y<sub>t1</sub> / Y<sub>t0</sub>)</div>
  <div class="eq-num">(1)</div>
</div>

<p>An elasticity above unity indicates faster-than-GDP material growth, values between zero and unity reflect relative decoupling, and negative values represent absolute decoupling. For public CPGs observed over firm-specific windows [<em>y</em><sub>0</sub>, <em>y</em><sub>1</sub>], real inflation-adjusted revenue and real plastic intensity <em>I<sub>i,t</sub><sup>real</sup></em> (kg plastic per $1,000 constant-dollar sales) are defined via index <em>P<sub>t</sub></em> &isin; {CPI-U, Grocery CPI}:</p>

<div class="equation">
  <div class="eq-body">I<sub>i,y1</sub><sup>real</sup> = W<sub>i,y1</sub> / [ R<sub>i,y1</sub> &middot; (P<sub>y0</sub> / P<sub>y1</sub>) ], &nbsp;&nbsp; &Delta;%I<sub>i</sub><sup>real</sup> = ( I<sub>i,y1</sub><sup>real</sup> / I<sub>i,y0</sub><sup>nom</sup> &minus; 1 ) &times; 100</div>
  <div class="eq-num">(2)</div>
</div>

<h3>2.2 Gas-Specific Social Cost Accounting and CAA Statutory Valuation</h3>
<p>EPA GHGRP reports facility methane in CO<sub>2</sub>-equivalent units using IPCC AR4 GWP-100 = 25. Pricing CO<sub>2</sub>e directly at SC-CO<sub>2</sub> systematically overstates landfill damages because methane exhibits high radiative forcing over a short atmospheric lifetime relative to persistent CO<sub>2</sub>. We first recover physical methane tonnes <em>M<sub>CH4</sub></em> = <em>E<sub>CH4,CO2e</sub></em> / 25, then apply EPA's Nov 2023 gas-specific valuation adjusted from 2020 USD to 2025 USD via BLS CPI-U factor <em>&phi;</em> = {{ "%.4f"|format(ledger.sc_ghg_2025_usd_basis.cpi_u_factor) }} (2020 annual 258.811 to 2025 annual 321.943):</p>

<div class="equation">
  <div class="eq-body">D<sub>2025</sub><sup>2.0%</sup> = M<sub>CO2</sub> &middot; ($210 &middot; &phi;) + (E<sub>CH4,CO2e</sub> / 25) &middot; ($2,000 &middot; &phi;) = M<sub>CO2</sub> &middot; ${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_co2_2025_usd_per_mt) }} + M<sub>CH4</sub> &middot; ${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_ch4_2025_usd_per_mt) }}</div>
  <div class="eq-num">(3)</div>
</div>

<p>To prevent double-counting or invalid eco-modulation discounts on statutory charges, effective EPR fees isolate California SB 54's non-modulatable flat plastic surcharges (+$0.03/lb Reuse + $0.26/lb Plastic Pollution Mitigation Fund = $0.29/lb) plus its $0.001 per plastic component charge:</p>

<div class="equation">
  <div class="eq-body">r<sub>CA,eff</sub>(c) = min(r<sub>base</sub>, 0.29) + max(0, r<sub>base</sub> &minus; 0.29) &middot; f<sub>eco</sub>(PCR, D4R), &nbsp;&nbsp; Fee<sub>CA</sub> = LB &middot; r<sub>CA,eff</sub> + 0.001 &middot; Units<sub>plastic</sub></div>
  <div class="eq-num">(4)</div>
</div>

<p>Colorado Final 2027 dues (which bake passive detriments directly into published rates) and Washington 2027 startup dues hold <em>f<sub>eco</sub></em> = 1.0, while negative Oregon reserve-credit rates (-$0.09/lb aluminum, -$0.04/lb HDPE) remain unmodulated. Finally, to avoid both mixing MRF processing costs with upstream WARM values and rewarding compostable PLA for anaerobic non-degradation in landfills, polymer carbon internalization compares annual EPR dues per short ton against pure WARM v16 manufacturing carbon intensity (|GHGRP<sub>SR</sub>| &middot; ${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_co2_2025_usd_per_mt) }}/t):</p>

<div class="equation">
  <div class="eq-body">&rho;<sub>p,j</sub><sup>C</sup> = (2,000 &middot; r<sub>p,j</sub>) / (|WARM<sub>p,SR</sub>| &middot; SC-CO<sub>2,2025</sub>), &nbsp;&nbsp; &rho;<sub>p,j</sub><sup>scrap</sup> = (2,204.62 &middot; r<sub>p,j</sub>) / Price<sub>p,NREL</sub></div>
  <div class="eq-num">(5)</div>
</div>

<h2>3. Fifty-Eight Years of Packaging Divergence (1960-2018)</h2>
<p>Standard public debate portrays total packaging growth as monotonically linked to economic growth. EPA Sustainable Materials Management (SMM) records crossed with World Bank constant-dollar GDP refute that premise for every curbside substrate except plastics. Per-capita U.S. containers and packaging generation peaked in {{ macro_sum.cp_peak_year }} at {{ "%.1f"|format(macro_sum.cp_peak_lb_per_capita) }} lb per person per year and declined thereafter. Across 1980 to 2018, while U.S. real GDP grew {{ "%.1f"|format(macro_d.windows['1980-2018'].real_gdp_growth_pct) }}%, paperboard landfilled per $1B of real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% ({{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }} million short tons net removed from annual landfilling as recycling captured {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% of incremental production). Plastic moved in the opposite direction: incremental capture reached just {{ "%.1f"|format(incap.plastic.incremental_capture_pct) }}%, sending {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of every incremental ton straight into landfills and raising plastic landfilled per $1B GDP by {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% (Figure 1).</p>

<figure>
  <div class="fig-label">Figure 1. U.S. Paperboard vs. Plastic Packaging Landfilled per $1B Constant-2015 USD GDP (1960-2018)</div>
  {{ svgs.fig1_macro_split }}
  <figcaption>Source: Author calculations merging U.S. EPA Sustainable Materials Management (SMM) Containers &amp; Packaging tables (1960-2018) with World Bank real GDP (constant 2015 USD). Paperboard landfilling collapsed after the 1980 peak (-87.7% per unit output), whereas plastic disposal intensity rose +9.2% over the same 38-year horizon.</figcaption>
</figure>

<p>Table 2 decomposes this divergence into formal generation and landfill elasticities. Between 2000 and 2018, total containers and packaging exhibited strong relative decoupling in generation (&epsilon; = {{ "%.3f"|format(macro_d.windows['2000-2018'].materials[0].e_gen_gdp) }}) and strong absolute decoupling in landfilling (&epsilon; = {{ "%.3f"|format(macro_d.windows['2000-2018'].materials[0].e_lf_gdp) }}). Steel, paperboard, and glass all achieved negative landfill elasticities ranging from {{ "%.3f"|format(w00.paper_paperboard.e_lf_gdp) }} for paperboard to {{ "%.3f"|format(w00.glass.e_lf_gdp) }} for glass. Plastics and wood pallets stand alone with positive 2000-2018 landfill elasticities (&epsilon; = +{{ "%.3f"|format(w00.plastic.e_lf_gdp) }} and +{{ "%.3f"|format(w00.wood.e_lf_gdp) }}). Crucially, Our World in Data trade-adjusted emissions confirm that industrial offshoring cannot explain domestic substrate divergence: the U.S. consumption-minus-territorial CO2 trade share rose from {{ "%.2f"|format(oc_1990.trade_co2_share_pct) }}% in {{ oc_1990.year }} to +{{ "%.2f"|format(oc_latest.trade_co2_share_pct) }}% in {{ oc_latest.year }}, yet U.S. domestic paper and metal recovery absorbed existing domestic waste streams through clear industrial buyers while domestic plastic disposal kept climbing.</p>

<div class="table-wrap">
  <div class="table-caption">Table 2. U.S. Packaging Mass Flows and GDP/Consumption Elasticities by Material (1960-2018)</div>
  <table>
    <thead>
      <tr>
        <th>EPA Material Category</th>
        <th class="num">2018 Gen (kt)</th>
        <th class="num">2018 Recyc %</th>
        <th class="num">2018 LF (kt)</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>gen</sub><br/>60-18</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>lf</sub><br/>60-18</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>lf</sub><br/>80-18</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>gen</sub><br/>00-18</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>lf</sub><br/>00-18</th>
        <th class="num" style="white-space:nowrap">&epsilon;<sub>cons</sub><br/>00-18</th>
      </tr>
    </thead>
    <tbody>
      {% for r in elasticity_rows %}
      <tr{% if r.label.startswith('Total') or r.label == 'Plastic' or r.label.startswith('Paper') %} class="emph"{% endif %}>
        <td>{{ r.label }}</td>
        <td class="num">{{ "{:,}".format(r.gen_2018_kt) }}</td>
        <td class="num">{{ "%.1f"|format(r.rec_rate_2018) }}%</td>
        <td class="num">{{ "{:,}".format(r.lf_2018_kt) }}</td>
        <td class="num">{{ "%.3f"|format(r.e60_gen) }}</td>
        <td class="num">{{ "%.3f"|format(r.e60_lf) }}</td>
        <td class="num">{{ "%.3f"|format(r.e80_lf) }}</td>
        <td class="num">{{ "%.3f"|format(r.e00_gen) }}</td>
        <td class="num {% if r.e00_lf > 0 %}amber{% else %}teal{% endif %}">{{ "%.3f"|format(r.e00_lf) }}</td>
        <td class="num">{{ "%.3f"|format(r.e00_cons) }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: Tonnages in thousand U.S. short tons (EPA SMM). Real GDP and household consumption from World Bank constant-2015 USD series. Negative elasticities denote absolute decoupling; plastic (&epsilon;<sub>lf</sub> = +0.577 in 2000-2018) is the sole major consumer packaging material still positively coupled to growth in landfills.</div>
</div>

<h2>4. Voluntary Corporate Pledges, Merger Artifacts, and Inflation Illusion (2018-2025)</h2>
<p>Between 2018 and 2025, major brand owners pledged voluntary virgin plastic reductions under the Ellen MacArthur Foundation (EMF) Global Commitment. Evaluating headline progress requires separating three confounding mechanisms: sample attrition, merger-and-acquisition entity inflation, and revenue-denominator price effects.</p>

<p>First, among all {{ all_sig.company_count }} EMF signatories reporting continuous numeric tonnage and Post-Consumer Recycled (PCR) content from 2018 to 2025, aggregate plastic weight appears to climb +{{ "%.2f"|format(all_sig.weight_chg_pct) }}% ({{ "%.2f"|format(all_sig.weight_2018_mt / 1e6) }}M to {{ "%.2f"|format(all_sig.weight_2025_mt / 1e6) }}M metric tonnes) and virgin resin increases +{{ "%.2f"|format(all_sig.virgin_chg_pct) }}%. Removing packaging converter signatories leaves {{ brands_only.company_count }} consistent consumer brands and retailers: Amcor's consolidation with Berry Global inflated upstream converter totals inside the pooled EMF ledger, masking brand behavior. Across the {{ brands_only.company_count }} consistent brands, total plastic mass stayed virtually flat at {{ "%.2f"|format(brands_only.weight_chg_pct) }}% ({{ "%.2f"|format(brands_only.weight_2018_mt / 1e6) }}M to {{ "%.2f"|format(brands_only.weight_2025_mt / 1e6) }}M MT), while weighted PCR content quadrupled from {{ "%.2f"|format(brands_only.weighted_pcr_2018_pct) }}% to {{ "%.2f"|format(brands_only.weighted_pcr_2025_pct) }}%, yielding a real -{{ "%.1f"|format(brands_only.virgin_chg_pct|abs) }}% net virgin plastic reduction driven disproportionately by European-headquartered firms (Unilever -36.0%, Nestle -28.0%, Henkel -45.7%, plus PepsiCo -26.3%) rather than U.S. volume cuts at Coca-Cola (+0.8% virgin).</p>

<p>Second, corporate ESG disclosures routinely normalize packaging tonnage against nominal revenue ("grams per dollar of revenue"). During the 2021-2024 inflationary surge, grocery and consumer prices rose roughly 25% to 30% without a corresponding physical contraction in shipped containers. Figure 2 and Table 3 apply Equation (2) across all {{ panel_count }} U.S. SEC-listed CPGs with multi-year matched EMF tonnage and 10-K revenues (plus Coty Inc., newly matched in 2025 at 15,766 MT across a single year). Nominally, all {{ panel_count }} CPGs report sharp intensity declines between -9.8% and -37.6%. Deflating each firm's revenue over its exact reporting window flips {{ flipped_food_count }} of {{ panel_count }} brands (Coca-Cola, Starbucks, McCormick, and Target) from negative nominal intensity to positive real packaging intensity growth under both overall CPI-U and Grocery CPI. For example, McCormick &amp; Company posted a -9.81% nominal intensity drop over 2019-2025, yet adding +15.37% physical plastic mass against +1.58% real CPI-U sales growth yields a +{{ "%.2f"|format(panel[7].real_food_kg_per_1k_chg_pct) }}% real Grocery-CPI plastic intensity increase.</p>

<figure>
  <div class="fig-label">Figure 2. Nominal vs. BLS Grocery-CPI Deflated Packaging Intensity Across 9 U.S. Public CPGs</div>
  {{ svgs.fig2_cpg_cpi_decoupling }}
  <figcaption>Source: Author calculations merging SEC EDGAR 10-K revenues, EMF 2026 plastic tonnage, and U.S. BLS Food-at-Home CPI (CUUR0000SAF11) over each company's exact disclosed window (2019-2025, 2019-2022 for WMT, 2020-2025 for KDP and TGT). Asterisks (*) denote the 4 firms whose decoupling sign flipped from apparent improvement to real worsening.</figcaption>
</figure>

<div class="table-wrap">
  <div class="table-caption">Table 3. Real CPI-Deflated Packaging Intensity, Profit Intensity, and Portfolio Statutory EPR Rates (U.S. CPG Panel)</div>
  <table>
    <thead>
      <tr>
        <th>Ticker</th>
        <th>Window</th>
        <th class="num">Plastic Wt</th>
        <th class="num">Nom. Rev</th>
        <th class="num">Nom. kg/$1k</th>
        <th class="num">CPI-U kg/$1k</th>
        <th class="num">Food kg/$1k</th>
        <th class="num">Virgin t/$1M EBIT</th>
        <th class="num">CA $/lb</th>
        <th class="num">CO $/lb</th>
        <th class="num">OR $/lb</th>
      </tr>
    </thead>
    <tbody>
      {% for r in panel %}
      <tr{% if r.decoupling_sign_flipped_by_food_cpi %} class="emph"{% endif %}>
        <td>{{ r.ticker }}</td>
        <td style="white-space:nowrap">{{ r.start_year }}-{{ (r.end_year|string)[2:] }}</td>
        <td class="num">{{ "%+.1f"|format(r.plastic_wt_chg_pct) }}%</td>
        <td class="num">{{ "%+.1f"|format(r.nominal_rev_chg_pct) }}%</td>
        <td class="num">{{ "%+.1f"|format(r.nominal_kg_per_1k_chg_pct) }}%</td>
        <td class="num {% if r.real_cpiu_kg_per_1k_chg_pct > 0 %}amber{% else %}teal{% endif %}">{{ "%+.1f"|format(r.real_cpiu_kg_per_1k_chg_pct) }}%</td>
        <td class="num {% if r.real_food_kg_per_1k_chg_pct > 0 %}amber{% else %}teal{% endif %}">{{ "%+.1f"|format(r.real_food_kg_per_1k_chg_pct) }}%{% if r.decoupling_sign_flipped_by_food_cpi %}*{% endif %}</td>
        <td class="num">{{ "%.1f"|format(r.latest_virgin_t_per_1m_op_inc) if r.latest_virgin_t_per_1m_op_inc is not none else "-" }}</td>
        <td class="num">${{ "%.2f"|format(r.ca_2027_rate_per_lb) }}</td>
        <td class="num">${{ "%.2f"|format(r.co_2027_rate_per_lb) }}</td>
        <td class="num">${{ "%.2f"|format(r.or_2027_rate_per_lb) }}</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>
  <div class="table-note">Notes: Cohort excludes Coty Inc. (COTY), linked in 2025 cross-sectional EMF disclosures (15,766 MT plastic; FY2025 $5.89B revenue) due to single-year weight reporting. All CA/CO/OR rates weight disclosed 17-resin mixes where available (KO, PEP, CL, MKC, TGT) and fall back to the symmetric 4-bucket blended plastic rate otherwise. * Denotes CPI sign-flip.</div>
</div>

<h2>5. Value-Chain Margin Inversion and MRF Spot-Price Exposure</h2>
<p>If upstream brands experience little real penalty from plastic growth, downstream economics reveal why disposal dominates recovery. Figure 3 reconciles FY2025 SEC EDGAR operating margins across four value-chain tiers alongside Northeast Recycling Council (NERC) quarterly MRF net commodity bale revenues. National waste and landfill operators (Waste Management, Republic Services, Waste Connections; combined revenue ${{ "%.2f"|format(ledger.value_chain_margins[0].revenue_usd_b) }}B) generate a {{ "%.2f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}% median GAAP operating margin ({{ "%.2f"|format(ledger.value_chain_margins[0].weighted_op_margin_pct) }}% weighted), nearly double the {{ "%.2f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}% median margin of the {{ sec_conv_count }} packaging converters (${{ "%.2f"|format(ledger.value_chain_margins[3].revenue_usd_b) }}B revenue) and 5.2 times the {{ "%.2f"|format(ledger.value_chain_margins[1].median_op_margin_pct) }}% margin of Northeast sorting-exposed hauler Casella Waste Systems (CWST).</p>

<p>Two structural asymmetries drive this margin inversion. First, permitted landfill airspace commands durable pricing power across regional oligopolies, even though real inflation-adjusted gate rates barely budged: EREF national average tipping fees climbed {{ "%.1f"|format(muni.eref_tip_fee_nominal_chg_2018_2024_pct) }}% nominally from ${{ "%.2f"|format(eref_18) }} in 2018 to ${{ "%.2f"|format(eref_24) }}/short ton in 2024, equal to {{ "%.1f"|format(muni.eref_tip_fee_real_cpiu_chg_2018_2024_pct) }}% in CPI-U constant dollars (and reaching $84.44/t in the Northeast). Second, sorting plants absorb full commodity spot-price and contamination risk. Across the {{ mrf_corr.quarter_count }} reported NERC quarters (2020-2025, excluding omitted 2023 quarters without interpolation), MRF net bale revenue covaries tightly with BLS Wastepaper PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_wastepaper_wpu0912) }}; quarterly first-difference r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_diff_mrf_net_vs_wastepaper_wpu0912) }}) and Plastic Resins PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_plastic_resin_wpu066) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_plastic_resin_wpu066) }}; first-difference r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_plastic_resin_wpu066) }}, {{ fmt_pval(mrf_corr.p_diff_mrf_net_vs_plastic_resin_wpu066) }}), while exhibiting no correlation with downstream finished corrugated box prices (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_corrugated_wpu091503) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_corrugated_wpu091503) }}). From a 2021-Q3 peak of ${{ "%.2f"|format(mrf_peak.with_residuals_usd_per_ton) }}/ton, MRF net resale dropped to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/ton in {{ mrf_latest.quarter }} as residual trash drag consumed {{ "%.1f"|format(mrf_latest.contamination_tax_pct) }}% of gross bale value, leaving a -${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton - mrf_latest.with_residuals_usd_per_ton) }}/ton operating deficit against NERC's ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/ton processing cost benchmark.</p>

<figure>
  <div class="fig-label">Figure 3. Value-Chain Operating Profit Margins (FY2025) and Quarterly MRF Resale Revenue Deficit</div>
  {{ svgs.fig3_margins_and_mrf }}
  <figcaption>Source: Author calculations from SEC EDGAR 10-K/20-F filings (Panel A) and NERC Blended MRF Commodity Value Reports across 12 published quarters, 2020-Q1 through 2025-Q4 with 2023 omitted rather than interpolated (Panel B).</figcaption>
</figure>

<h2>6. Climate Externalities, Entity Boundaries, and Material Carbon Leverage</h2>
<p>Evaluating packaging climate externalities requires enforcing strict physical gas differentiation, constant-dollar alignment, and entity-boundary matching. A widespread analytical error values EPA GHGRP landfill methane (reported in AR4 CO<sub>2</sub>e) at SC-CO<sub>2</sub>, which overstates true gas-specific landfill climate damage by {{ "%.2f"|format(lf.naive_overstatement_multiple) }}x (${{ "%.2f"|format(lf.naive_gwp100_co2e_externality_usd_b) }}B versus ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B under 2025-USD SC-CH<sub>4</sub>). Equally critical, cross-matching corporate profits against national emissions demands separating firm-owned sites from industry aggregates: of {{ up.active_facility_count }} active U.S. GHGRP packaging-chain sites emitting {{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT CO<sub>2</sub>e, exactly {{ up.matched_converter_facility_count }} sites belong to the {{ sec_conv_count }} SEC packaging converters (emitting {{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT), while {{ up.resin_plant_count }} independent chemical resin plants account for {{ "%.2f"|format(up.resin_plants_fossil_mmt) }} MMT, or {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }} times the fossil emissions of downstream plastic packaging and foam converters ({{ "%.2f"|format(up.plastic_pkg_mfg_fossil_mmt) }} MMT).</p>

<div class="table-wrap">
  <div class="table-caption">Table 4. Entity-Matched Unpriced Climate Externalities and Material Losses (2025 USD Basis &amp; Discount-Rate Sensitivity)</div>
  <table>
    <thead>
      <tr>
        <th style="width:28%">System Layer &amp; Entity Boundary</th>
        <th style="width:27%">Physical Burden (Verified Scope)</th>
        <th class="num" style="width:12%">2.5% Rate</th>
        <th class="num" style="width:12%">2.0% Central</th>
        <th class="num" style="width:12%">1.5% Rate</th>
        <th style="width:9%">Matched EBIT</th>
      </tr>
    </thead>
    <tbody>
      <tr class="emph">
        <td><strong>Matched Converter Plants</strong> ({{ up.matched_converter_facility_count }} active sites)</td>
        <td>{{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT fossil CO2e</td>
        <td class="num">${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['2.5%'].usd_2025 / 1000.0) }}B</td>
        <td class="num amber">${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B</td>
        <td class="num">${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['1.5%'].usd_2025 / 1000.0) }}B</td>
        <td>${{ "%.2f"|format(up.converter_op_income_usd_b) }}B ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}%)</td>
      </tr>
      <tr>
        <td>All Active U.S. Chain Plants ({{ up.active_facility_count }} sites; incl. {{ up.resin_plant_count }} resin)</td>
        <td>{{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT fossil CO2e (excl. 71 zero sites)</td>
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
        <td>NREL Landfilled Plastics ({{ "{:,}".format(muni.nrel_landfilled_metric_kt) }} kt MT / {{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }}M st)</td>
        <td>${{ "%.1f"|format(muni.nrel_lost_plastic_value_2019_usd_b) }}B lost scrap (2019 USD); ${{ "%.2f"|format(muni.municipal_plastic_tipping_2024_usd_b) }}B gate (2024 USD)</td>
        <td class="num">-</td>
        <td class="num">-</td>
        <td class="num">-</td>
        <td>CPGs: ${{ "%.1f"|format(muni.cpg_op_income_usd_b) }}B</td>
      </tr>
    </tbody>
  </table>
  <div class="table-note">Notes: EPA Nov 2023 SC-GHG (2025 emission year) inflated from 2020 USD to 2025 USD via BLS CPI-U (1.2439x): SC-CO2 = ${{ "%.1f"|format(sc_co2_rates['2.5%'].usd_2025) }} (2.5%), ${{ "%.1f"|format(sc_co2_rates['2.0%'].usd_2025) }} (2.0%), ${{ "%.1f"|format(sc_co2_rates['1.5%'].usd_2025) }} (1.5%); SC-CH4 = ${{ "%.1f"|format(sc_ch4_rates['2.5%'].usd_2025) }}, ${{ "%.1f"|format(sc_ch4_rates['2.0%'].usd_2025) }}, ${{ "%.1f"|format(sc_ch4_rates['1.5%'].usd_2025) }}/MT. Municipal landfills include public/private sites outside Big-3 SEC perimeter; NREL scrap (2019 USD) and tipping fees (2024 USD) are reported unsummed.</div>
</div>

<p>On the landfill side, WARM v16 reveals two counter-intuitive carbon asymmetries illustrated in Figure 4. First, buried plastics sit virtually inert inside landfills (0.02 MTCO<sub>2</sub>e/short ton across PET, HDPE, LDPE, PP, and PS); the {{ "%.2f"|format(lf.physical_ch4_mmt) }} million tonnes of physical methane emitted by U.S. landfills originate overwhelmingly from organic food scraps and paper decomposition. Plastics' true climate penalty resides upstream in chemical polymerization and embodied hydrocarbon feedstocks. Second, mass-based diversion metrics badly misallocate abatement capital across curbside materials. Across the five curbside-modeled EPA C&amp;P streams ({{ "%.1f"|format(pig.modeled_curbside_share_of_total_cp_pct) }}% of the {{ "{:,}".format(pig.total_cp_landfilled_2018_kt|int) }} kt total after setting aside wood pallets at 6,780 kt and residual packaging at 270 kt), aluminum accounts for just {{ "%.1f"|format(pig.stream_carbon_leverage[0].modeled_curbside_mass_share_pct) }}% of curbside landfill weight (1,000 kt) yet {{ "%.1f"|format(pig.stream_carbon_leverage[0].carbon_opp_share_pct) }}% of total uncaptured WARM v16 recycling carbon savings ({{ "%.2f"|format(pig.stream_carbon_leverage[0].carbon_to_mass_leverage) }}x leverage). Recycling those 1 million tons of landfilled aluminum captures {{ "%.2f"|format(pig.stream_carbon_leverage[0].uncaptured_mmtco2e_per_yr) }} MMTCO<sub>2</sub>e annually, nearly matching the {{ "%.2f"|format(pig.stream_carbon_leverage[3].uncaptured_mmtco2e_per_yr) }} MMTCO<sub>2</sub>e from all 10.1 million tons of landfilled plastics ({{ "%.2f"|format(pig.stream_carbon_leverage[3].carbon_to_mass_leverage) }}x leverage), while glass registers {{ "%.2f"|format(pig.stream_carbon_leverage[4].carbon_to_mass_leverage) }}x carbon-to-mass leverage.</p>

<figure>
  <div class="fig-label">Figure 4. Share of Curbside Landfill Mass vs. Share of Missed WARM v16 Recycling Carbon Savings</div>
  {{ svgs.fig4_carbon_leverage }}
  <figcaption>Source: Author calculations merging 2018 EPA SMM landfilled C&amp;P tonnage (five curbside-modeled streams totaling 23,420 kt, or 76.9% of 30,470 kt total C&amp;P; Wood pallets at 6,780 kt [22.3%] and Other at 270 kt [0.9%] lack curbside MRF pathways) with EPA WARM v16 recycling-minus-landfill emission factors.</figcaption>
</figure>

<h2>7. Statutory Policy Mechanisms: 2027 CAA EPR Schedules vs. Deposit Return Systems</h2>
<p>Public policy has deployed two primary instruments to correct split packaging incentives: consumer-facing Deposit Return Systems (DRS) and producer-facing EPR fee schedules. Across the 10 U.S. bottle bill states ({{ "%.2f"|format(pol_dep.bottle_bill_population_millions) }}M residents, {{ "%.1f"|format(pol_dep.bottle_bill_us_pop_share_pct) }}% of the U.S. population), Container Recycling Institute (CRI) audits indicate a {{ "%.0f"|format(pol_dep.on_deposit_avg_pct) }}% average beverage container recycling rate versus {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% in non-deposit states (a {{ "%.2f"|format(pol_dep.capture_multiple) }}x multiple), directly addressing The Recycling Partnership's finding that {{ "%.0f"|format(trp.lost_at_household_pct) }}% of U.S. residential recyclables never reach the curbside bin (Figure 5). Deposit size exerts sharp price elasticity: 5-cent states average {{ "%.1f"|format(pol_dep.five_cent_states_avg_2025_pct) }}% in 2025 (from Maine 69% and New York 68% down to Massachusetts 33%), whereas 10-cent states average {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% excluding Connecticut (Oregon 88%, Michigan 69%). Raising Connecticut's deposit from 5 cents to 10 cents in January 2024 pushed reported redemption from 44% (2023) to 65% (2024) and 92% (2025), yielding an all-in 10-cent mean of {{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}%; however, CRI cautions that Connecticut's 92% figure reflects substantial cross-border arbitrage from 5-cent New York, underscoring why deposit levels must be harmonized across state borders.</p>

<figure>
  <div class="fig-label">Figure 5. 2025 U.S. Beverage Container Redemption Rates by Statutory Deposit Value</div>
  {{ svgs.fig5_deposit_return }}
  <figcaption>Source: Container Recycling Institute (CRI) 2023-2025 state audits across 9 reporting bottle bill states (Iowa omitted due to direct reporting variance). *Connecticut raised its deposit from $0.05 to $0.10 in Jan 2024; 2025 92% reflects cross-border 5c NY arbitrage.</figcaption>
</figure>

<h3>7.1 Cross-State Anatomy of the 2027 CAA EPR Schedules</h3>
<p>Seven U.S. states covering {{ "%.2f"|format(pol_epr.epr_population_millions) }}M residents ({{ "%.1f"|format(pol_epr.epr_us_pop_share_pct) }}% U.S. share; {{ "%.1f"|format(pol_epr.combined_drs_or_epr_us_pop_share_pct) }}% combined with bottle bills) have enacted packaging EPR statutes. By late 2026, CAA published {{ caa.total_published_line_items }} statutory line items for 2027 across California Preliminary ({{ caa.schedules.california_2027.row_count }} categories), Colorado Final ({{ caa.schedules.colorado_2027.row_count }}), Oregon Final and Base ({{ caa.schedules.oregon_2027.row_count }}), and Washington Early Startup ({{ caa.schedules.washington_2027_early.row_count }}), while Maine (LD 1541 RFP pending), Minnesota (HF 3911, 2029 launch), and Maryland (SB 901, plans due 2028) remain unpublished. To provide balanced regional context without Sunbelt selection bias, EREF tipping-fee benchmarks show non-EPR states spanning both low-fee markets (Texas $38-$43/t, Florida $52-$53/t) and high-fee Northeast/Midwest markets (Pennsylvania $83.98-$85.45/t, Ohio $52.28-$62.00/t), proving high landfill fees alone did not trigger EPR.</p>

<div class="table-wrap">
  <div class="table-caption">Table 5. Official 2027 CAA Statutory Producer Fee Matrix Across 11 Canonical Packaging Formats ($/lb)</div>
  <table>
    <thead>
      <tr>
        <th style="width:28%">Canonical Packaging Format</th>
        <th style="width:22%">Compliance Boundary</th>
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
  <div class="table-note">Source: Circular Action Alliance official October 2026 PDFs. CA All-In layers +$0.03/lb Reuse + $0.26/lb PPMF weight fee on plastics (excluding $0.001/component fee). OR Final reflects ~$80M returned reserves. Uncoated Molded Fiber reflects CA all-forms ($0.02/lb) vs. CO/OR foodserviceware ($0.35-$0.43/lb).</div>
</div>

<p>Table 5 and Figure 6 reveal three starkly different statutory philosophies. Colorado invests 92 cents per producer dollar into collection and MRF sorting and enforces the steepest recyclability spread: corrugated ($0.10/lb) and clear PET ($0.18/lb) sit below flexible PE film ($0.62/lb), multi-layer laminates ($0.78/lb), and foamed polystyrene ($2.09/lb). Consequently, Target faces a 3.4x higher portfolio fee rate than Coca-Cola in Colorado ($0.61/lb vs. $0.18/lb; Table 3). Oregon invests 88 cents directly into MRF operations and sorting, returning roughly $80 million in one-time reserves in 2027 so net invoiced dues turn negative for aluminum (-$0.09/lb) and clear HDPE (-$0.04/lb), while keeping PE film at $0.12/lb ($0.29/lb base). By contrast, California directs 59 cents of every dollar to state regulatory funds (PPMF, CalRecycle, closure), layering a flat +$0.29/lb weight surcharge plus $0.001 per plastic component across all plastic resins regardless of recyclability. As a result, clear PET ($0.41/lb) and HDPE ($0.39/lb) pay roughly four times more than plastic-free corrugated ($0.03/lb), uncoated molded fiber ($0.02/lb), and aluminum ($0.01/lb), yet lightweight flexible wrappers absorb an additional hidden penalty: CA's $0.001/component fee adds +$0.0907/lb to a 5 g sachet (90.72 units/lb) and +$0.0454/lb to a 10 g snack pouch, versus +$0.0012/lb on a 380 g rigid shipper.</p>

<figure>
  <div class="fig-label">Figure 6. Cross-State Statutory 2027 EPR Producer Fee Rates Across Selected Packaging Formats ($/lb)</div>
  {{ svgs.fig6_epr_polymer_rates }}
  <figcaption>Source: Verbatim line items parsed from CAA 2027 state PDF schedules (CA Prelim All-In, CO Final, OR Base Pre-Reserve, and OR Final Net of Reserves). Plastic-free fiber and metals sit at or below $0.10/lb (with OR negative credits), whereas plastic surcharges and recyclability maluses push films, laminates, EPS, and PLA up to $0.41-$2.09/lb.</figcaption>
</figure>

<h3>7.2 Polymer Pricing Relative to Scrap Markets and Bio-Polymer Distortions</h3>
<p>Comparing verbatim CAA 2027 polymer rates against NREL bale midpoint values and pure WARM v16 manufacturing carbon values via Equation (5) demonstrates both EPR's market-clearing potential and a striking blind spot for bio-polymers (Table 6). In Colorado, fees on difficult polymers dramatically exceed secondary market values (17.09x scrap value on LDPE film, 104.72x on EPS foam) and exceed manufacturing carbon damages on EPS (6.40x). In Oregon Final, returning reserves pulls PE film to $0.12/lb (3.31x NREL midpoint, 0.51x carbon) and HDPE negative, yet compostable PLA faces $0.50/lb net of reserves ($0.89/lb base), equal to 1.56x to 2.78x manufacturing carbon damages and more than double PET ($0.19/lb). Across 19.94 million metric tonnes of disclosed corporate plastic in EMF 2026, bio-polymers represent only {{ "%.1f"|format(comp_emf_mt) }} MT ({{ "%.4f"|format(comp_emf_share_pct) }}%), lack U.S. industrial sorting loops, and remain penalized across all active 2027 schedules, while polycoated paperboard (plastic-lined cartons) triggers California's plastic surcharge at $0.36/lb compared with $0.02/lb on uncoated molded fiber.</p>

<div class="table-wrap">
  <div class="table-caption">Table 6. 2027 CAA Polymer Rates Relative to NREL Bale Values and 2025-USD Manufacturing Carbon Damages</div>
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
  <div class="table-note">Notes: Polymer rates map directly to verbatim CAA rows rather than broad bucket averages (e.g., OR Final PE Film = $0.12/lb vs. $0.56/lb for multi-layer laminates). Mfg C ($/st) equals WARM v16 |source_reduction| MTCO2e/st multiplied by $261.2/MT (2025 USD, 2.0% rate); WARM v16 omits PVC. PLA rates use the CAA Compostable bucket ($0.45 CA, $0.27 CO, $0.50 OR Final, $0.89 OR Base).</div>
</div>

<h3>7.3 Unit-Level Substitution Economics: Landed TCO and Nesting Freight Break-Even</h3>
<p>Evaluating producer material switching requires incorporating Bill of Materials (BOM), freight cube density, warehousing, and statutory EPR inside a unified Landed TCO model at 1,000 units. Modeling three illustrative packaging transitions over a 600-mile truckload haul ($3.25/mile, 26 pallets/truckload) highlights the operational role of pallet nesting density. Replacing a rigid EPS insulated cold shipper (50 units/pallet, 0.38 kg, 0% PCR) with a nestable uncoated molded fiber shipper (220 units/pallet, 0.55 kg, 85% PCR) achieves origin cost savings (0-mile break-even) despite higher material BOM ($1.95 vs. $1.80) and mass, yielding net TCO savings of ${{ "{:,.0f}".format(swap_rows[0].savings_1k) }}/1k units in California, ${{ "{:,.0f}".format(swap_rows[1].savings_1k) }}/1k in Colorado, and ${{ "{:,.0f}".format(swap_rows[2].savings_1k) }}/1k in Oregon while reducing CO<sub>2</sub>e by {{ "%.1f"|format(swap_rows[0].co2_red_pct) }}%. Swapping a flint glass bottle for an aluminum can similarly breaks even at origin (${{ "%.0f"|format(swap_rows[6].savings_1k) }}-${{ "%.0f"|format(swap_rows[8].savings_1k) }}/1k savings, -{{ "%.1f"|format(swap_rows[6].co2_red_pct) }}% CO<sub>2</sub>e). Conversely, transitioning a dense 32 oz virgin PP container to an uncoated high-PCR molded fiber tub with a modest BOM premium and slight cube improvement breaks even immediately in California ($16.52/1k savings at 600 mi due to CA's plastic surcharge and $0.001/component fee) but requires longer hauls of {{ swap_rows[4].breakeven }} in Colorado and {{ swap_rows[5].breakeven }} in Oregon to overcome unit BOM differentials.</p>

<h2>8. Policy Recommendations, Supply-Chain Implications, and Limitations</h2>
<p>The empirical evidence converges on a structural conclusion: U.S. packaging waste persists not from consumer apathy or technological impossibility, as 80.9% corrugated recovery already proves, but from asymmetric pricing across production, municipal sorting, and disposal.</p>

<ul class="academic-list">
  <li><strong>For Policymakers:</strong> First, pair universal 10-cent deposit return systems ({{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% ex-CT capture vs. {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% baseline) with packaging EPR rather than treating curbside recycling alone as sufficient, and harmonize deposits across adjacent states to eliminate cross-border arbitrage observed between New York and Connecticut. Second, channel EPR dues toward municipal sorting operations and closed-loop infrastructure (following Colorado's 92c/$1 and Oregon's 88c/$1 operational allocation rather than California's 59c regulatory split) while indexing modulation explicitly to WARM lifecycle carbon leverage so high-leverage aluminum (5.04x) receives priority over low-leverage glass (0.16x) and bio-polymer fee distortions are corrected. Third, keep legal producer compliance liability on brand owners rather than upstream converters, and mandate CPI-adjusted reporting alongside absolute virgin resin tonnages.</li>
  <li><strong>For Corporate Supply Chains and Investors:</strong> First, treat 2027 EPR exposure as a balance-sheet design problem centered on resin and format selection: high-film retailers face a {{ "%.1f"|format(panel[8].co_2027_rate_per_lb / panel[0].co_2027_rate_per_lb) }}x per-pound penalty over clear-PET beverage bottlers in Colorado, while California's flat surcharge + component fee penalizes lightweight plastic-lined composites ($0.36/lb) and sachets (+$0.091/lb component adder at 5 g). Second, prioritize uncoated mono-material repulpable fiber, aluminum, and clear PET/HDPE with verified nesting cube efficiency rather than unrecyclable bio-polymers or fiber-plastic laminates. Third, transition MRF relationships from volatile spot-scrap revenue sharing to producer-funded fee-for-service sorting contracts.</li>
  <li><strong>For Consumers and Municipal Programs:</strong> First, consumer recycling compliance follows financial incentives rather than moral suasion: {{ "%.0f"|format(trp.lost_at_household_pct) }}% of household recyclables miss the bin under uncompensated curbside collection. Second, prioritizing recovery of aluminum cans (5.04x WARM carbon leverage per ton) and clean corrugated cardboard (80.9% recovery loop) yields orders-of-magnitude greater climate abatement than lightweight low-value films. Third, keeping plastic film and bags out of single-stream curbside bins directly prevents the {{ "%.1f"|format(mrf_latest.contamination_tax_pct) }}% MRF contamination tax observed in {{ mrf_latest.quarter }}.</li>
</ul>

<div class="table-wrap">
  <div class="table-caption">Table 7. Explicit Identification Boundaries, Caveats, and Methodological Scope</div>
  <table>
    <thead>
      <tr>
        <th style="width:28%">Analytical Dimension</th>
        <th style="width:72%">Boundary, Caveat, and Non-Extrapolation Guardrail</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td><strong>Municipal vs. SEC Boundary</strong></td>
        <td>EPA GHGRP covers all 1,333 U.S. MSW landfills (public and private); Big-3 SEC EBIT ($9.32B) represents only WM, RSG, and WCN and is contextual rather than an exact matched firm denominator.</td>
      </tr>
      <tr>
        <td><strong>State Rate Extrapolation</strong></td>
        <td>ME, MN, and MD have not published per-pound schedules; ME is omitted due to stalled RFP. All statutory rates derive strictly from published CA, CO, OR, and WA 2027 documents.</td>
      </tr>
      <tr>
        <td><strong>NERC Sparse Sample</strong></td>
        <td>NERC reports 12 available Northeast MRF quarters (2023 omitted rather than interpolated); correlations report exact two-tailed p-values alongside quarterly first differences to guard against trend confounding.</td>
      </tr>
      <tr>
        <td><strong>CT Before/After Deposit Caveat</strong></td>
        <td>Connecticut's 44%-to-92% jump reflects a single-state pre/post comparison contaminated by 5c-to-10c NY cross-border arbitrage rather than a causal Difference-in-Differences estimate.</td>
      </tr>
      <tr>
        <td><strong>Global Footprint Share</strong></td>
        <td>EMF discloses global corporate plastic mass; U.S. EPR modeling assumes an explicit user-editable U.S./covered share (active 7-state EPR population = 20.9% of U.S.; brand geographic shares vary).</td>
      </tr>
      <tr>
        <td><strong>WARM v16 Domain Limits</strong></td>
        <td>WARM v16 reflects U.S. national grid assumptions, assigns zero landfilling methane decay to inert fossil polymers, lacks PVC factors, and is applied on a pure source-reduction basis for polymer carbon comparisons.</td>
      </tr>
    </tbody>
  </table>
</div>

<h2>References</h2>
<div class="refs">
  <p>Bureau of Labor Statistics (BLS). 2026. <em>Producer Price Index and Consumer Price Index Public API v1 (Series WPU066, WPU0912, WPU091503, WPU0561, CUUR0000SA0, CUUR0000SAF11, 2006-2025)</em>. U.S. Department of Labor. https://www.bls.gov/data/</p>
  <p>Circular Action Alliance (CAA). 2026a. <em>California SB 54 Preliminary 2027 Producer Fee Schedule</em>. Circular Action Alliance. https://circularactionalliance.org/ca-2027-producer-fees/</p>
  <p>Circular Action Alliance (CAA). 2026b. <em>Colorado HB 22-1355 Final 2027 Producer Dues Schedule</em>. Circular Action Alliance. https://circularactionalliance.org/co-2027-producer-dues/</p>
  <p>Circular Action Alliance (CAA). 2026c. <em>Oregon SB 582 Final 2027 Producer Fee Schedule (Base and Net of Reserves)</em>. Circular Action Alliance. https://circularactionalliance.org/or-2027-producer-fees/</p>
  <p>Circular Action Alliance (CAA). 2026d. <em>Washington SB 5284 Early 2027 Producer Fee Schedule</em>. Circular Action Alliance. https://circularactionalliance.org/wa-2027-early-fees/</p>
  <p>Container Recycling Institute (CRI). 2025. <em>Bottle Bill Resource Guide: State Beverage Container Redemption Audits (2023-2025)</em>. https://www.container-recycling.org/</p>
  <p>Ellen MacArthur Foundation (EMF). 2026. <em>The Global Commitment 2026 Progress Report Data Sheet</em>. https://gc-data.emf.org/</p>
  <p>Environmental Research &amp; Education Foundation (EREF). 2024. <em>Analysis of MSW Landfill Tipping Fees (2018-2024)</em>. https://erefdn.org/analyzing-msw-landfill-tipping-fees/</p>
  <p>Kronmal, Richard A. 1993. "Spurious Correlation and the Fallacy of the Ratio Standard Revisited." <em>Journal of the Royal Statistical Society Series A</em> 156 (3): 379-392.</p>
  <p>Milbrandt, Anelia, Kamyria Coney, Alex Badgett, and Gregg T. Beckham. 2022. "Quantification and Evaluation of Plastic Waste in the United States." <em>Resources, Conservation and Recycling</em> 183: 106363.</p>
  <p>Northeast Recycling Council (NERC). 2020-2025. <em>Blended Value of a Ton of Recyclables Reports (Quarterly Series)</em>. https://nerc.org/news-and-updates/press-releases</p>
  <p>Our World in Data (OWID). 2025. <em>CO2 and Greenhouse Gas Emissions Dataset (Territorial and Consumption-Based CO2, 1960-2024)</em>. https://ourworldindata.org/co2-emissions</p>
  <p>The Recycling Partnership (TRP). 2024. <em>State of Recycling: Present and Future of Residential Recycling in the U.S.</em> https://recyclingpartnership.org/residential-recycling-report/</p>
  <p>U.S. Census Bureau. 2025. <em>Annual Estimates of the Resident Population for the United States and States (NST-EST2024-ALLDATA)</em>.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2020. <em>Advancing Sustainable Materials Management: 2018 Fact Sheet and Containers and Packaging Data Tables (1960-2018)</em>. Washington, D.C.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2023a. <em>Report on the Social Cost of Greenhouse Gases: Estimates Incorporating Recent Scientific Advances</em>. Washington, D.C. https://www.epa.gov/environmental-economics/scghg</p>
  <p>U.S. Environmental Protection Agency (EPA). 2023b. <em>Waste Reduction Model (WARM) Version 16 Emission Factors and Documentation</em>. Washington, D.C.</p>
  <p>U.S. Environmental Protection Agency (EPA). 2024. <em>Greenhouse Gas Reporting Program (GHGRP) Envirofacts Facility and Sector Emissions API (2019-2023)</em>. https://data.epa.gov/efservice/</p>
  <p>U.S. Securities and Exchange Commission (SEC). 2026. <em>EDGAR XBRL CompanyFacts Financial Statements API (Forms 10-K and 20-F)</em>. https://data.sec.gov/api/xbrl/companyfacts/</p>
  <p>World Bank. 2025. <em>World Development Indicators API (Constant 2015 USD GDP, Household Consumption, Population, 1960-2025)</em>. https://data.worldbank.org/</p>
</div>

</body>
</html>
"""


MD_TEMPLATE = r"""---
title: "The Political Economy of U.S. Packaging Waste: Split Incentives, Unpriced Externalities, and the 2027 Statutory Pricing Regime"
author: "Conner Kupferberg (connerkup@gmail.com)"
date: "December 2026"
subtitle: "Empirical Working Paper v1.0 | Code & Open Data: https://github.com/connerkup/ecometrics"
---

## Abstract

Between 1960 and 2018, the United States expanded real GDP by {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% while decoupling landfill mass for fiber, ferrous metal, and glass packaging; paperboard landfilling per $1 billion of real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% after 1980, whereas plastic landfilling per unit of output rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}%. Why did markets clear corrugated fiber and metals while leaving {{ "%.1f"|format(nrel.total_landfilled_kt / 1000.0) }} million metric tonnes ({{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }} million short tons) of post-consumer plastic in landfills annually? Linking {{ catalog.sources|length }} federal, corporate, and statutory datasets across {{ emf.company_count }} Ellen MacArthur Foundation (EMF) signatories, {{ sec.company_count + sec_waste_count }} SEC EDGAR 10-K/20-F filers, {{ up.active_facility_count }} active EPA GHGRP industrial plants, 1,333 municipal landfills, and {{ caa.total_published_line_items }} Circular Action Alliance (CAA) 2027 Extended Producer Responsibility (EPR) rate items yields four core results. First, deflating SEC revenues by firm-specific U.S. BLS CPI windows flips {{ flipped_food_count }} of {{ panel_count }} major U.S. consumer brands from apparent plastic intensity reductions to real increases. Second, value-chain margins are structurally inverted: Big-3 landfill operators earn a {{ "%.1f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}% median operating margin versus {{ "%.1f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}% for packaging converters and {{ "%.1f"|format(ledger.value_chain_margins[1].median_op_margin_pct) }}% for sorting-heavy haulers, while quarterly MRF net bale revenue tracks spot recovered paper (r = {{ "%.2f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_wastepaper_wpu0912) }}) and fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/ton against ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/ton sorting costs. Third, valuing EPA Nov 2023 social costs at a 2.0% discount rate in 2025 USD (${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_co2_2025_usd_per_mt) }}/t CO2, ${{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_ch4_2025_usd_per_mt) }}/t CH4) shows matched Scope 1 damages of ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }} billion across {{ up.matched_converter_facility_count }} converter-owned plants ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of converter operating profit) and ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }} billion across U.S. landfills. Fourth, 2027 EPR schedules reverse historic subsidies but diverge sharply across states, compressing resin spreads in California (+$0.29/lb flat surcharge plus $0.001/component), penalizing EPS at ${{ "%.2f"|format(co_poly['PS / EPS'].rate_usd_per_lb) }}/lb in Colorado, and taxing compostable PLA above PET despite {{ "%.4f"|format(comp_emf_share_pct) }}% adoption.

**JEL Codes:** Q53, Q58, L65, H23, D22 | **Interactive Companion:** https://ecometrics.connerkupferberg.com/

## Summary of Core Empirical Findings

1. **The 58-Year Substrate Split:** Since 1980, recycling absorbed {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% of new paperboard generation (removing {{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons from landfills), while {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of incremental plastic generation entered landfills.
2. **Inflation Illusion in Corporate Pledges:** Among {{ panel_count }} public U.S. CPGs with matched multi-year 10-K and EMF disclosures, CPI-U and Grocery CPI adjustments flip {{ flipped_food_count }} firms ({{ panel|selectattr('decoupling_sign_flipped_by_food_cpi')|map(attribute='ticker')|join(', ') }}) from nominal decoupling to worsening real packaging intensity.
3. **Value-Chain Margin Inversion & Tipping-Fee Erosion:** National landfill gate fees rose {{ "%.1f"|format(muni.eref_tip_fee_nominal_chg_2018_2024_pct) }}% nominally (2018 to 2024) but fell {{ "%.1f"|format(muni.eref_tip_fee_real_cpiu_chg_2018_2024_pct|abs) }}% in CPI-U real dollars, while Big-3 landfill margins ({{ "%.2f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}%) nearly double converter margins ({{ "%.2f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}%).
4. **Entity-Matched Carbon & Climate Asymmetry:** Removing 71 zero-emission EPA sites leaves {{ up.active_facility_count }} active plants (${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B Scope 1 damages at 2.0%, 2025 USD), with {{ up.resin_plant_count }} chemical resin plants emitting {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x the fossil CO2e of downstream plastic packaging plants.
5. **Policy Incidence & Statutory Calibration:** Ten-cent bottle deposits average {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% redemption excluding Connecticut ({{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}% all-in) versus {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% without deposits, whereas published 2027 CAA EPR rates place {{ "%.2f"|format(or_fin_poly['Compostable PLA'].epr_to_carbon_value_ratio) }}x to {{ "%.2f"|format(co_poly['PS / EPS'].epr_to_carbon_value_ratio) }}x manufacturing carbon multiples across bio-polymers and foamed resins.

## 1. Introduction and the Split-Incentive Puzzle

Over nearly six decades, the United States demonstrated that rising aggregate consumption need not expand municipal landfill tonnage proportionally across all packaging materials. Following a 1980 peak, total U.S. containers and packaging mass buried in landfills declined {{ "%.1f"|format(mats_fate.total_cp.summary.landfilled_vs_peak_pct|abs) }}% by 2018 even as real GDP grew {{ "%.1f"|format(macro_sum.real_gdp_growth_1960_2018_pct) }}% from 1960 onward. Corrugated cardboard achieved an {{ "%.1f"|format(mats_fate.paper_paperboard.summary.recycling_rate_2018_pct) }}% recovery rate, aluminum cans commanded high industrial scrap value, and steel cans reached {{ "%.1f"|format(mats_fate.steel.summary.recycling_rate_2018_pct) }}% recycling. Plastics represent the conspicuous anomaly: plastic packaging generation multiplied rapidly after 1980, yet post-consumer plastic recycling hovered near 5% in National Renewable Energy Laboratory (NREL) national accounts while {{ "%.1f"|format(nrel.landfilled_share_pct) }}% was landfilled (Milbrandt et al., 2022).

This paper evaluates why voluntary corporate commitments and decentralized municipal collection failed to close the plastic loop and how newly enacted U.S. Extended Producer Responsibility (EPR) statutes alter the economic equilibrium starting in 2027. Rather than treating packaging waste as a behavioral failure by households or an undifferentiated "all packaging" sustainability problem, the empirical record points to a textbook split-incentive market failure. Consumer Packaged Goods (CPG) firms and converters capture private unit-cost, barrier-shelf-life, and freight cube savings when adopting multi-layer films, foamed polystyrene, and lightweight polyolefins. Municipal Material Recovery Facilities (MRFs) and local governments absorb contamination penalties and volatile secondary scrap revenue when those formats enter residential carts, while vertically integrated landfill operators monetize scarce permitted disposal capacity at nearly twice converters' operating margins.

Our analysis makes four contributions relative to prior life-cycle and policy literature. First, we integrate {{ catalog.sources|length }} live or audited primary datasets into a single normalized schema connecting physical mass flows, corporate revenue deflators, facility-level greenhouse gas inventories, and statutory fee schedules. Second, we identify an inflation illusion in corporate intensity metrics: deflating nominal revenue by Bureau of Labor Statistics (BLS) consumer price series reverses claimed progress at {{ flipped_food_count }} of {{ panel_count }} U.S. public CPGs. Third, we impose strict entity-boundary and unit hygiene: separating converter-owned EPA facilities from independent chemical resin producers, translating AR4 methane CO2e into physical CH4 tonnes priced under EPA's Nov 2023 gas-specific Social Cost of Greenhouse Gases (SC-GHG) adjusted to 2025 USD, and converting NREL metric tonnes to U.S. short tons before computing tipping costs. Fourth, we evaluate the first 226 verbatim statutory line items published in October 2026 by Circular Action Alliance (CAA) for 2027 across California, Colorado, Oregon, and Washington against empirical scrap bale prices, WARM v16 manufacturing carbon values, and multi-echelon Total Cost of Ownership (TCO) break-even freight curves.

## 2. Data Architecture, Measurement Definitions, and Methodology

All quantitative claims in this working paper derive from reproducible ingestion scripts compiled into a 13-table analytical warehouse. No confidential firm records, paid consultant forecasts, or interpolated missing quarters are used. Table 1 documents the scope, period, and harmonization rules across all datasets.

**Table 1. Primary Empirical Data Sources and Normalization Boundaries**

| Source & System of Record | Empirical Scope & Observations | Period | Key Harmonization Applied |
|---|---|---|---|
| EMF Global Commitment | {{ emf.company_count }} disclosing signatories (weight, PCR %, D4R %, recyclable %, 17-resin mix) | 2018-2025 | Trailing zero scrubbing; merger cohort split; 17-to-6 resin crosswalk |
| SEC EDGAR XBRL 10-K/20-F | {{ sec.company_count + sec_waste_count }} public issuers ({{ sec_conv_count }} converters, {{ sec_cpg_count }} CPGs, {{ sec_waste_count }} waste operators) | 2018-2025 | Exact EMF reporting-year join; GAAP EBIT fallback tagged |
| US EPA GHGRP (Plants & Landfills) | {{ up.active_facility_count }} active US plants (71 zero sites excluded); 1,333 MSW landfills | 2019-2023 | Separates fossil CO2e from BIO-CO2; separates AR4 CH4 CO2e (GWP=25) |
| US EPA SMM & WARM v16 | 8 C&P material fate tables; 12 WARM v16 packaging factors | 1960-2018; 2023 | Excludes Wood (6,780 kt) & Other (270 kt) from curbside MRF denominator |
| World Bank, OWID & BLS APIs | Real 2015-USD GDP & consumption; trade CO2; 6 monthly PPI/CPI series | 1960-2025 | CPI-U and Grocery CPI deflators aligned to firm windows |
| NERC, EREF, NREL & TRP | {{ mrf_corr.quarter_count }} MRF quarters; EREF gate rates; NREL 7 polymers; TRP 2024 audit | 2018-2025 | Omitted 2023 NERC quarters preserved; NREL MT converted to short tons |
| EPA SC-GHG & CAA 2027 Schedules | Nov 2023 SC-GHG (1.5%/2.0%/2.5%); {{ caa.total_published_line_items }} CAA items; 10 DRS states; Census 2024 | 2023-2027 | 2020-to-2025 USD CPI-U factor (1.2439x); verbatim CA/CO/OR/WA PDF rows |

### 2.1 Macroeconomic Elasticities and Deflated Intensity

Log-arc elasticities of packaging generation $G_{m,t}$ and landfill disposal $L_{m,t}$ with respect to real GDP $Y_t$ over $[t_0, t_1]$ avoid spurious Kronmal (1993) ratio-vs-ratio correlations:

$$\varepsilon_m^{\text{gen},Y} = \frac{\ln(G_{m,t_1} / G_{m,t_0})}{\ln(Y_{t_1} / Y_{t_0})}, \qquad \varepsilon_m^{\text{lf},Y} = \frac{\ln(L_{m,t_1} / L_{m,t_0})}{\ln(Y_{t_1} / Y_{t_0})} \qquad (1)$$

Real CPG plastic intensity $I_{i,y_1}^{\text{real}}$ over each firm's exact matched window $[y_0, y_1]$ under BLS price index $P_t \in \{\text{CPI-U}, \text{Grocery CPI}\}$ is computed as:

$$I_{i,y_1}^{\text{real}} = \frac{W_{i,y_1}}{R_{i,y_1} \cdot (P_{y_0}/P_{y_1})}, \qquad \Delta\% I_i^{\text{real}} = \left(\frac{I_{i,y_1}^{\text{real}}}{I_{i,y_0}^{\text{nom}}} - 1\right) \times 100 \qquad (2)$$

### 2.2 Gas-Specific Social Cost Accounting and CAA Statutory Valuation

Recovering physical methane tonnes $M_{\text{CH4}} = E_{\text{CH4,CO2e}} / 25$ and inflating EPA Nov 2023 SC-GHG (2.0% rate) to 2025 USD via CPI-U factor $\phi = {{ "%.4f"|format(ledger.sc_ghg_2025_usd_basis.cpi_u_factor) }}$ yields:

$$D_{2025}^{2.0\%} = M_{\text{CO2}} \cdot \text{USD }{{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_co2_2025_usd_per_mt) }} + M_{\text{CH4}} \cdot \text{USD }{{ "%.1f"|format(ledger.sc_ghg_2025_usd_basis.sc_ch4_2025_usd_per_mt) }} \qquad (3)$$

Effective California SB 54 rates isolate the non-modulatable +$0.29/lb flat plastic surcharge plus $0.001/plastic component, while Colorado Final, Washington Startup, and Oregon negative-credit items hold eco-modulation neutral:

$$r_{\text{CA,eff}} = \min(r_{\text{base}}, 0.29) + \max(0, r_{\text{base}} - 0.29) f_{\text{eco}}(\text{PCR}, \text{D4R}), \quad \text{Fee}_{\text{CA}} = \text{LB} \cdot r_{\text{CA,eff}} + 0.001 \cdot \text{Units}_{\text{plastic}} \qquad (4)$$

Polymer internalization compares annual EPR dues against pure WARM v16 manufacturing carbon value and NREL bale midpoint prices:

$$\rho_{p,j}^{C} = \frac{2,000 \cdot r_{p,j}}{|\text{WARM}_{p,\text{SR}}| \cdot \text{SC-CO}_{2,2025}}, \qquad \rho_{p,j}^{\text{scrap}} = \frac{2,204.62 \cdot r_{p,j}}{\text{Price}_{p,\text{NREL}}} \qquad (5)$$

## 3. Fifty-Eight Years of Packaging Divergence (1960-2018)

Per-capita U.S. containers and packaging mass peaked in {{ macro_sum.cp_peak_year }} at {{ "%.1f"|format(macro_sum.cp_peak_lb_per_capita) }} lb per person. Between 1980 and 2018, while U.S. real GDP grew {{ "%.1f"|format(macro_d.windows['1980-2018'].real_gdp_growth_pct) }}%, paperboard landfilled per $1B real GDP fell {{ "%.1f"|format(macro_sum.paper_lf_per_gdp_1980_2018_chg_pct|abs) }}% ({{ "%.1f"|format(macro_sum.paper_pulled_from_landfills_1980_2018_mmt) }}M short tons removed via {{ "%.1f"|format(incap.paper_paperboard.incremental_capture_pct) }}% incremental capture), while plastic landfilled per $1B real GDP rose {{ "%.1f"|format(macro_sum.plastic_lf_per_gdp_1980_2018_chg_pct) }}% as {{ "%.1f"|format(incap.plastic.incremental_landfill_pct) }}% of incremental tonnage went to landfills.

![Figure 1. U.S. Paperboard vs. Plastic Packaging Landfilled per $1B Real GDP (1960-2018)](fig1_macro_split.png)

**Table 2. U.S. Packaging Mass Flows and Elasticities by Material (1960-2018)**

| Material | 2018 Gen (kt) | 2018 Recyc % | 2018 LF (kt) | e_gen (60-18) | e_lf (60-18) | e_lf (80-18) | e_gen (00-18) | e_lf (00-18) | e_cons (00-18) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in elasticity_rows %}| {{ r.label }} | {{ "{:,}".format(r.gen_2018_kt) }} | {{ "%.1f"|format(r.rec_rate_2018) }}% | {{ "{:,}".format(r.lf_2018_kt) }} | {{ "%.3f"|format(r.e60_gen) }} | {{ "%.3f"|format(r.e60_lf) }} | {{ "%.3f"|format(r.e80_lf) }} | {{ "%.3f"|format(r.e00_gen) }} | {{ "%.3f"|format(r.e00_lf) }} | {{ "%.3f"|format(r.e00_cons) }} |
{% endfor %}

Our World in Data trade-adjusted CO2 shows the U.S. net import emissions share rose from {{ "%.2f"|format(oc_1990.trade_co2_share_pct) }}% ({{ oc_1990.year }}) to +{{ "%.2f"|format(oc_latest.trade_co2_share_pct) }}% ({{ oc_latest.year }}), confirming domestic substrate divergence stems from domestic recovery market mechanics rather than trade offshoring alone.

## 4. Voluntary Corporate Pledges, Merger Artifacts, and Inflation Illusion (2018-2025)

Removing converter M&A distortion (Amcor acquiring Berry Global) leaves {{ brands_only.company_count }} consistent EMF brands that held total plastic flat ({{ "%.2f"|format(brands_only.weight_chg_pct) }}%) and raised PCR content from {{ "%.2f"|format(brands_only.weighted_pcr_2018_pct) }}% to {{ "%.2f"|format(brands_only.weighted_pcr_2025_pct) }}%, trimming virgin plastic {{ "%.1f"|format(brands_only.virgin_chg_pct|abs) }}% led by European signatories. Among {{ panel_count }} multi-year SEC-matched U.S. CPGs, CPI deflation flips {{ flipped_food_count }} brands (Coca-Cola, Starbucks, McCormick, Target) from apparent intensity reductions to real packaging increases.

![Figure 2. Nominal vs. Grocery-CPI Deflated Packaging Intensity Across 9 U.S. CPGs](fig2_cpg_cpi_decoupling.png)

**Table 3. Real CPI-Deflated Intensity and Statutory EPR Rates Across 9 U.S. CPGs**

| Ticker | Window | Plastic Wt | Nom. Rev | Nom. kg/$1k | CPI-U kg/$1k | Food kg/$1k | Virgin t/$1M EBIT | CA $/lb | CO $/lb | OR $/lb |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in panel %}| {{ r.ticker }} | {{ r.start_year }}-{{ (r.end_year|string)[2:] }} | {{ "%+.1f"|format(r.plastic_wt_chg_pct) }}% | {{ "%+.1f"|format(r.nominal_rev_chg_pct) }}% | {{ "%+.1f"|format(r.nominal_kg_per_1k_chg_pct) }}% | {{ "%+.1f"|format(r.real_cpiu_kg_per_1k_chg_pct) }}% | {{ "%+.1f"|format(r.real_food_kg_per_1k_chg_pct) }}%{% if r.decoupling_sign_flipped_by_food_cpi %}*{% endif %} | {{ "%.1f"|format(r.latest_virgin_t_per_1m_op_inc) }} | ${{ "%.2f"|format(r.ca_2027_rate_per_lb) }} | ${{ "%.2f"|format(r.co_2027_rate_per_lb) }} | ${{ "%.2f"|format(r.or_2027_rate_per_lb) }} |
{% endfor %}

## 5. Value-Chain Margin Inversion and MRF Spot-Price Exposure

Big-3 landfill giants earn a {{ "%.2f"|format(ledger.value_chain_margins[0].median_op_margin_pct) }}% FY2025 median operating margin versus {{ "%.2f"|format(ledger.value_chain_margins[3].median_op_margin_pct) }}% for {{ sec_conv_count }} converters and {{ "%.2f"|format(ledger.value_chain_margins[1].median_op_margin_pct) }}% for NE hauler CWST. EREF tipping fees climbed {{ "%.1f"|format(muni.eref_tip_fee_nominal_chg_2018_2024_pct) }}% nominally (2018 to 2024) but fell {{ "%.1f"|format(muni.eref_tip_fee_real_cpiu_chg_2018_2024_pct|abs) }}% in CPI-U real terms. Across {{ mrf_corr.quarter_count }} reported NERC quarters (2023 omitted), net MRF resale tracks Wastepaper PPI (r = {{ "%.4f"|format(mrf_corr.r_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_mrf_net_vs_wastepaper_wpu0912) }}; first-diff r = {{ "%.4f"|format(mrf_corr.r_diff_mrf_net_vs_wastepaper_wpu0912) }}, {{ fmt_pval(mrf_corr.p_diff_mrf_net_vs_wastepaper_wpu0912) }}) and fell to ${{ "%.2f"|format(mrf_latest.with_residuals_usd_per_ton) }}/ton in {{ mrf_latest.quarter }} against ${{ "%.2f"|format(mrf.processing_cost_benchmark_usd_per_ton) }}/ton sorting costs.

![Figure 3. Value-Chain Operating Margins and Quarterly MRF Net Bale Value](fig3_margins_and_mrf.png)

## 6. Climate Externalities, Entity Boundaries, and Material Carbon Leverage

Removing 71 zero-emission EPA sites isolates {{ up.active_facility_count }} active plants ({{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT CO2e, ${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B at 2.0%, 2025 USD), within which {{ up.matched_converter_facility_count }} SEC-matched converter plants emit {{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT (${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B, or {{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}% of matched EBIT). Chemical resin plants ({{ up.resin_plant_count }} sites) emit {{ "%.1f"|format(up.resin_to_plastic_mfg_multiple) }}x downstream plastic packaging plants. Landfill gas-specific valuation yields ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B versus ${{ "%.2f"|format(lf.naive_gwp100_co2e_externality_usd_b) }}B under naive CO2e ({{ "%.2f"|format(lf.naive_overstatement_multiple) }}x overstatement). Converting NREL's {{ "{:,}".format(muni.nrel_landfilled_metric_kt) }} kt metric plastics to {{ "%.1f"|format(muni.nrel_landfilled_short_tons_kt / 1000.0) }}M short tons yields ${{ "%.2f"|format(muni.municipal_plastic_tipping_2024_usd_b) }}B in 2024 tipping fees alongside ${{ "%.1f"|format(muni.nrel_lost_plastic_value_2019_usd_b) }}B lost scrap (2019 USD).

**Table 4. Entity-Matched Climate Externalities (2025 USD Across Ramsey Discount Rates)**

| System Layer & Boundary | Physical Burden | 2.5% Rate | 2.0% Central | 1.5% Rate | Matched EBIT |
|---|---|---:|---:|---:|---|
| Matched Converter Plants ({{ up.matched_converter_facility_count }} sites) | {{ "%.2f"|format(up.matched_converter_fossil_mmt) }} MMT CO2e | ${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['2.5%'].usd_2025 / 1000.0) }}B | ${{ "%.2f"|format(up.matched_converter_externality_2025_usd_b) }}B | ${{ "%.2f"|format(up.matched_converter_fossil_mmt * sc_co2_rates['1.5%'].usd_2025 / 1000.0) }}B | ${{ "%.2f"|format(up.converter_op_income_usd_b) }}B ({{ "%.1f"|format(up.matched_converter_externality_to_profit_pct) }}%) |
| All Active U.S. Chain Plants ({{ up.active_facility_count }} sites) | {{ "%.2f"|format(up.fossil_co2e_mmt) }} MMT CO2e | ${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['2.5%']) }}B | ${{ "%.2f"|format(up.climate_externality_2025_usd_b) }}B | ${{ "%.2f"|format(up.climate_externality_sensitivity_usd_b['1.5%']) }}B | Industry scope |
| U.S. Municipal Landfills (1,333 sites) | {{ "%.3f"|format(lf.physical_ch4_mmt) }} MMT CH4 + {{ "%.2f"|format(lf.fossil_co2_mmt) }} MMT CO2 | ${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['2.5%']) }}B | ${{ "%.2f"|format(lf.gas_specific_externality_2025_usd_b) }}B | ${{ "%.2f"|format(lf.gas_specific_sensitivity_usd_b['1.5%']) }}B | Big-3: ${{ "%.2f"|format(lf.big3_waste_op_income_usd_b) }}B |
| NREL Landfilled Plastics | ${{ "%.1f"|format(muni.nrel_lost_plastic_value_2019_usd_b) }}B scrap (2019); ${{ "%.2f"|format(muni.municipal_plastic_tipping_2024_usd_b) }}B gate (2024) | - | - | - | CPGs: ${{ "%.1f"|format(muni.cpg_op_income_usd_b) }}B |

![Figure 4. Share of Curbside Landfill Mass vs. Missed WARM v16 Carbon Savings](fig4_carbon_leverage.png)

## 7. Statutory Policy Mechanisms: 2027 CAA EPR Schedules vs. Deposit Return Systems

Bottle bills achieve {{ "%.0f"|format(pol_dep.on_deposit_avg_pct) }}% recycling vs. {{ "%.0f"|format(pol_dep.non_deposit_avg_pct) }}% baseline ({{ "%.2f"|format(pol_dep.capture_multiple) }}x), averaging {{ "%.1f"|format(pol_dep.ten_cent_ex_ct_avg_2025_pct) }}% across Oregon and Michigan at 10 cents (vs. {{ "%.1f"|format(pol_dep.ten_cent_states_avg_2025_pct) }}% including Connecticut's 92% arbitrage-inflated surge). Meanwhile, CAA's 226 published 2027 categories reveal sharp cross-state divergence between Colorado's MRF-funded recyclability gradient, Oregon's negative reserve-credit structure, and California's flat +$0.29/lb surcharge plus $0.001/component fee (adding +$0.0907/lb on 5 g pouches).

![Figure 5. 2025 U.S. Beverage Container Redemption Rates by Deposit Value](fig5_deposit_return.png)

**Table 5. Official 2027 CAA Statutory Producer Fee Matrix Across 11 Canonical Packaging Formats ($/lb)**

| Canonical Packaging Format | CA Base | CA All-In | CO Final | OR Base | OR Final | WA Early |
|---|---:|---:|---:|---:|---:|---:|
{% for r in caa.cross_state_canonical_formats %}| {{ r.format }} | {{ fmt_rate(r.ca_2027_base) }} | {{ fmt_rate(r.ca_2027_all_in) }} | {{ fmt_rate(r.co_2027_final) }} | {{ fmt_rate(r.or_2027_base) }} | {{ fmt_rate(r.or_2027_final) }} | ${{ "%.3f"|format(r.wa_2027_early) }} |
{% endfor %}

![Figure 6. Cross-State Statutory 2027 EPR Fee Rates Across Selected Formats](fig6_epr_polymer_rates.png)

**Table 6. 2027 CAA Polymer Rates Relative to NREL Bale Values and 2025-USD Manufacturing Carbon Damages**

| Polymer | NREL LF (kt) | Scrap ($/MT) | Mfg C ($/st) | CA $/lb | CA C-X | CO $/lb | CO Scrap-X | CO C-X | OR Fin | OR Fin C-X | OR Base | OR Base C-X |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{% for r in polymer_table_rows %}| {{ r.polymer }} | {{ "{:,}".format(r.nrel_kt) if r.nrel_kt else "-" }} | {{ "${:.0f}".format(r.bale_mid) if r.bale_mid else "None" }} | {{ "${:.0f}".format(r.cval_st) if r.cval_st else "None" }} | ${{ "%.2f"|format(r.ca_rate) }} | {{ "%.2f"|format(r.ca_cx) ~ "x" if r.ca_cx is not none else "-" }} | ${{ "%.2f"|format(r.co_rate) }} | {{ "%.1f"|format(r.co_bx) ~ "x" if r.co_bx is not none else "-" }} | {{ "%.2f"|format(r.co_cx) ~ "x" if r.co_cx is not none else "-" }} | {{ fmt_rate(r.or_fin_rate) }} | {{ "%.2f"|format(r.or_fin_cx) ~ "x" if r.or_fin_cx is not none else "-" }} | ${{ "%.2f"|format(r.or_base_rate) }} | {{ "%.2f"|format(r.or_base_cx) ~ "x" if r.or_base_cx is not none else "-" }} |
{% endfor %}

At 600-mile truckload hauls, nestable uncoated molded fiber replaces EPS foam cold shippers at immediate origin break-even (saving ${{ "{:,.0f}".format(swap_rows[0].savings_1k) }}/1k units in CA, ${{ "{:,.0f}".format(swap_rows[1].savings_1k) }}/1k in CO, ${{ "{:,.0f}".format(swap_rows[2].savings_1k) }}/1k in OR; -{{ "%.1f"|format(swap_rows[0].co2_red_pct) }}% CO2e). Transitioning a virgin PP tub to an uncoated molded fiber tub breaks even at origin in CA ($16.52/1k savings), at {{ swap_rows[4].breakeven }} in CO, and at {{ swap_rows[5].breakeven }} in OR.

## 8. Policy Recommendations, Supply-Chain Implications, and Limitations

- **For Policymakers:** Pair harmonized 10-cent deposit systems with EPR fee-for-service sorting contracts, weight modulation by WARM carbon leverage (aluminum 5.04x vs. glass 0.16x), fix bio-polymer fee distortions (PLA at 1.56x-2.78x manufacturing carbon in OR despite 0.0006% adoption), and require CPI-adjusted disclosures alongside absolute virgin tonnages.
- **For Supply Chains:** Design out high-fee films, laminates, EPS, and plastic-coated fiber ($0.36/lb CA surcharge) in favor of uncoated molded fiber, corrugated, aluminum, or clear PET/HDPE with verified nesting density.
- **For Consumers:** Recognize that {{ "%.0f"|format(trp.lost_at_household_pct) }}% household capture losses stem from missing deposit incentives; prioritize high-leverage aluminum and clean corrugated loops while keeping plastic film out of curbside MRFs.

**Table 7. Explicit Identification Boundaries and Methodological Caveats**

| Analytical Dimension | Boundary & Guardrail |
|---|---|
| Municipal vs. SEC Boundary | EPA GHGRP covers all 1,333 U.S. landfills; Big-3 SEC EBIT ($9.32B) covers WM/RSG/WCN only. |
| State Rate Extrapolation | ME, MN, and MD lack published schedules; all rates come strictly from published CA, CO, OR, WA documents. |
| NERC Sparse Sample | n = 12 published quarters (2023 omitted); levels reported alongside exact p-values and first differences. |
| CT Before/After Deposit Caveat | Single-state pre/post surge includes NY cross-border arbitrage rather than a formal DiD counterfactual. |
| Global Footprint Share | EMF reports global weights; 20.9% U.S. EPR population coverage implies brand regional weights vary. |
| WARM v16 Domain Limits | Reflects U.S. grid assumptions; assigns zero landfill decay to fossil polymers; omits PVC. |

## References

- Bureau of Labor Statistics (BLS). 2026. PPI & CPI Public API v1 (2006-2025). https://www.bls.gov/data/
- Circular Action Alliance (CAA). 2026. Official 2027 Producer Fee & Dues Schedules (CA, CO, OR, WA). https://circularactionalliance.org/
- Container Recycling Institute (CRI). 2025. Bottle Bill Redemption Audits (2023-2025). https://www.container-recycling.org/
- Ellen MacArthur Foundation (EMF). 2026. Global Commitment 2026 Progress Report Data Sheet. https://gc-data.emf.org/
- Environmental Research & Education Foundation (EREF). 2024. Analysis of MSW Landfill Tipping Fees (2018-2024). https://erefdn.org/analyzing-msw-landfill-tipping-fees/
- Kronmal, Richard A. 1993. "Spurious Correlation and the Fallacy of the Ratio Standard Revisited." JRSS Series A 156 (3): 379-392.
- Milbrandt et al. 2022. "Quantification and Evaluation of Plastic Waste in the United States." Resources, Conservation and Recycling 183: 106363.
- Northeast Recycling Council (NERC). 2020-2025. Blended Value of a Ton of Recyclables Reports. https://nerc.org/
- Our World in Data (OWID). 2025. CO2 and Greenhouse Gas Emissions Dataset. https://ourworldindata.org/co2-emissions
- The Recycling Partnership (TRP). 2024. State of Recycling Report. https://recyclingpartnership.org/residential-recycling-report/
- U.S. Census Bureau. 2025. Annual Resident Population Estimates (NST-EST2024-ALLDATA).
- U.S. EPA. 2020, 2023a, 2023b, 2024. SMM Containers & Packaging (1960-2018); SC-GHG Nov 2023 Report; WARM v16; GHGRP Envirofacts API.
- U.S. SEC EDGAR & World Bank. 2025-2026. XBRL CompanyFacts API & World Development Indicators API.
"""


def _assert_hygiene(text: str, label: str) -> None:
    if "\u2014" in text:
        raise AssertionError(f"Em dash (\\u2014) found in {label}")
    m = BRAND_GUARD_RE.search(text)
    if m:
        raise AssertionError(f"Blocked brand reference '{m.group(0)}' found in {label}")


def _rasterize_svgs_for_docx(svgs: Mapping[str, str], tmp_dir: Path) -> None:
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

    # Check extracted PDF text & page count
    pdf_doc = pymupdf.open(str(pdf_path))
    pdf_text = "\n".join(page.get_text("text") for page in pdf_doc)
    page_count = len(pdf_doc)
    pdf_doc.close()
    _assert_hygiene(pdf_text, PDF_NAME)

    # Render DOCX via Pandoc from Markdown + clean native-aspect PNGs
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
