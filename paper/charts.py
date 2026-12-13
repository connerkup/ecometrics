"""Generate publication-grade vector SVG figures from verified EcoMetrics JSON datasets."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
import html
import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

REPO_ROOT = Path(__file__).resolve().parent.parent
REAL_DIR = REPO_ROOT / "web" / "public" / "data" / "real"

# Cohesive restrained academic palette matching EcoMetrics
TEAL = "#0F766E"
AMBER = "#B45309"
SLATE_DARK = "#0F172A"
SLATE_TEXT = "#334155"
SLATE_MUTED = "#64748B"
SLATE_LIGHT = "#94A3B8"
SLATE_BAR = "#CBD5E1"
GRID_COLOR = "#E2E8F0"
BG_WHITE = "#FFFFFF"

FONT_SANS = "'Inter', 'Segoe UI', Arial, sans-serif"


def _esc(val: Any) -> str:
    return html.escape(str(val), quote=True)


def fmt_half_up(val: float, places: int = 1) -> str:
    """Format floating-point numbers using consistent round-half-up tie-breaking."""
    q = Decimal("1" if places == 0 else "0." + ("0" * (places - 1)) + "1")
    return str(Decimal(str(val)).quantize(q, rounding=ROUND_HALF_UP))


def _load_real(filename: str) -> Dict[str, Any]:
    return json.loads((REAL_DIR / filename).read_text(encoding="utf-8"))


def _svg_open(width: int, height: int, aria_label: str) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        f'width="100%" role="img" aria-label="{_esc(aria_label)}" '
        f'style="background:{BG_WHITE};font-family:{FONT_SANS};display:block;">'
    )


def build_fig1_macro_split(composite: Mapping[str, Any]) -> str:
    """Fig 1: Paperboard vs. Plastic Landfilled per $1B Constant-2015 GDP (1960-2018, linear axis)."""
    series = composite["macro_decoupling"]["yearly_series"]
    summary = composite["macro_decoupling"]["summary"]
    w, h = 720, 320
    pad_l, pad_r, pad_t, pad_b = 58, 30, 44, 42
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b

    years = [int(r["year"]) for r in series]
    paper = [float(r["paper_lf_t_per_bn_gdp"]) for r in series]
    plastic = [float(r["plastic_lf_t_per_bn_gdp"]) for r in series]
    y_max = 3600.0
    yr_min, yr_max = 1960.0, 2018.0

    def x_pos_yr(yr: int) -> float:
        return pad_l + ((float(yr) - yr_min) / (yr_max - yr_min)) * pw

    def y_pos(v: float) -> float:
        return pad_t + ph - (v / y_max) * ph

    parts = [_svg_open(w, h, "U.S. Paperboard vs. Plastic Packaging Landfilled per $1B Real GDP (1960-2018)")]

    # Y gridlines
    for tick in (0, 1000, 2000, 3000):
        yy = y_pos(tick)
        parts.append(f'<line x1="{pad_l}" y1="{yy:.1f}" x2="{w - pad_r}" y2="{yy:.1f}" stroke="{GRID_COLOR}" stroke-width="1"/>')
        lbl = "0" if tick == 0 else f"{tick:,}"
        parts.append(f'<text x="{pad_l - 8}" y="{yy + 3.5:.1f}" text-anchor="end" font-size="10" fill="{SLATE_MUTED}">{lbl}</text>')

    parts.append(f'<text x="{pad_l}" y="{pad_t - 16}" font-size="10" font-weight="600" fill="{SLATE_MUTED}">SHORT TONS LANDFILLED / $1B CONSTANT-2015 USD GDP (PROPORTIONAL TIME AXIS)</text>')

    # X axis baseline and proportional tick marks
    parts.append(f'<line x1="{pad_l}" y1="{pad_t + ph}" x2="{w - pad_r}" y2="{pad_t + ph}" stroke="{SLATE_LIGHT}" stroke-width="1"/>')
    labeled_years = {1960, 1970, 1980, 1990, 2000, 2010, 2018}
    for yr in sorted(labeled_years | set(years)):
        xx = x_pos_yr(yr)
        tick_h = 5 if yr in labeled_years else 3
        parts.append(f'<line x1="{xx:.1f}" y1="{pad_t + ph}" x2="{xx:.1f}" y2="{pad_t + ph + tick_h}" stroke="{SLATE_LIGHT}" stroke-width="1"/>')
        if yr in labeled_years:
            parts.append(f'<text x="{xx:.1f}" y="{pad_t + ph + 18}" text-anchor="middle" font-size="10" fill="{SLATE_TEXT}">{yr}</text>')

    # 1980 peak marker line
    x80 = x_pos_yr(1980)
    parts.append(f'<line x1="{x80:.1f}" y1="{pad_t}" x2="{x80:.1f}" y2="{pad_t + ph}" stroke="{SLATE_LIGHT}" stroke-width="1" stroke-dasharray="3,3"/>')
    parts.append(f'<text x="{x80 + 5:.1f}" y="{pad_t + 12}" font-size="9.5" fill="{SLATE_MUTED}">1980 landfill peak</text>')

    # Polylines plotted at exact calendar-year coordinates
    pap_pts = " ".join(f"{x_pos_yr(yr):.1f},{y_pos(v):.1f}" for yr, v in zip(years, paper))
    pla_pts = " ".join(f"{x_pos_yr(yr):.1f},{y_pos(v):.1f}" for yr, v in zip(years, plastic))
    parts.append(f'<polyline fill="none" stroke="{TEAL}" stroke-width="2.4" points="{pap_pts}"/>')
    parts.append(f'<polyline fill="none" stroke="{AMBER}" stroke-width="2.4" points="{pla_pts}"/>')

    # Points & end annotations
    for yr, v in zip(years, paper):
        parts.append(f'<circle cx="{x_pos_yr(yr):.1f}" cy="{y_pos(v):.1f}" r="2.8" fill="{TEAL}"/>')
    for yr, v in zip(years, plastic):
        parts.append(f'<circle cx="{x_pos_yr(yr):.1f}" cy="{y_pos(v):.1f}" r="2.8" fill="{AMBER}"/>')

    x_end = x_pos_yr(years[-1])
    y_pap_end = y_pos(paper[-1])
    y_pla_end = y_pos(plastic[-1])
    pap_chg = summary["paper_lf_per_gdp_1980_2018_chg_pct"]
    pla_chg = summary["plastic_lf_per_gdp_1980_2018_chg_pct"]
    y_pla_lbl = y_pos(1120.0)
    parts.append(f'<line x1="{x_end:.1f}" y1="{y_pla_end:.1f}" x2="{x_end:.1f}" y2="{y_pla_lbl + 4:.1f}" stroke="{AMBER}" stroke-width="0.9" stroke-dasharray="2,2"/>')
    parts.append(f'<text x="{x_end - 4:.1f}" y="{y_pla_lbl:.1f}" text-anchor="end" font-size="9.8" font-weight="600" fill="{AMBER}">Plastic: {plastic[-1]:.0f} t ({pla_chg:+.1f}% vs 1980)</text>')
    parts.append(f'<text x="{x_end - 4:.1f}" y="{y_pap_end + 15:.1f}" text-anchor="end" font-size="9.8" font-weight="600" fill="{TEAL}">Paperboard: {paper[-1]:.0f} t ({pap_chg:+.1f}% vs 1980)</text>')

    # Legend top-right
    parts.append(f'<rect x="{w - 220}" y="12" width="10" height="3" fill="{TEAL}"/>')
    parts.append(f'<text x="{w - 205}" y="17" font-size="10" fill="{SLATE_TEXT}">Paperboard</text>')
    parts.append(f'<rect x="{w - 125}" y="12" width="10" height="3" fill="{AMBER}"/>')
    parts.append(f'<text x="{w - 110}" y="17" font-size="10" fill="{SLATE_TEXT}">Plastic</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_fig2_cpg_cpi_decoupling(composite: Mapping[str, Any]) -> str:
    """Fig 2: Nominal vs. Sector-Matched BLS CPI Deflated Packaging Intensity across 9 US CPGs."""
    panel = sorted(
        composite["cpg_real_decoupling"]["cpi_deflated_cpg_panel"],
        key=lambda r: float(r.get("real_sector_kg_per_1k_chg_pct", r["real_food_kg_per_1k_chg_pct"])),
        reverse=True,
    )
    short_names = {
        "KO": "Coca-Cola",
        "PEP": "PepsiCo",
        "CL": "Colgate",
        "WMT": "Walmart",
        "SBUX": "Starbucks",
        "MDLZ": "Mondelez",
        "KDP": "Keurig Dr Pepper",
        "MKC": "McCormick",
        "TGT": "Target",
    }
    short_idx = {
        "Food at Home": "Food",
        "Food Away From Home": "FAFH",
        "Personal Care": "Care",
        "Core Goods": "Goods",
        "CPI-U All Items": "CPI-U",
    }
    w, h = 720, 355
    pad_l, pad_r, pad_t, pad_b = 205, 58, 42, 34
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    x_min, x_max = -42.0, 22.0

    def x_pos(val: float) -> float:
        return pad_l + ((val - x_min) / (x_max - x_min)) * pw

    x0 = x_pos(0.0)
    parts = [_svg_open(w, h, "Nominal versus Sector-Matched BLS CPI deflated plastic intensity change across 9 SEC CPGs")]

    for tick in (-40, -30, -20, -10, 0, 10, 20):
        xx = x_pos(tick)
        stroke = SLATE_MUTED if tick == 0 else GRID_COLOR
        sw = 1.2 if tick == 0 else 1.0
        parts.append(f'<line x1="{xx:.1f}" y1="{pad_t}" x2="{xx:.1f}" y2="{pad_t + ph}" stroke="{stroke}" stroke-width="{sw}"/>')
        parts.append(f'<text x="{xx:.1f}" y="{pad_t + ph + 16}" text-anchor="middle" font-size="9.5" fill="{SLATE_MUTED}">{tick:+}%</text>')

    row_h = ph / len(panel)
    bar_h = row_h * 0.31
    for i, r in enumerate(panel):
        cy = pad_t + i * row_h + row_h * 0.5
        nom = float(r["nominal_kg_per_1k_chg_pct"])
        real_s = float(r.get("real_sector_kg_per_1k_chg_pct", r["real_food_kg_per_1k_chg_pct"]))
        flipped = bool(r.get("decoupling_sign_flipped_by_sector_cpi", r["decoupling_sign_flipped_by_food_cpi"]))
        idx_tag = short_idx.get(str(r.get("sector_cpi_label") or ""), "CPI")
        lbl = f"{short_names.get(r['ticker'], r['ticker'])} ({r['start_year']}-{str(r['end_year'])[2:]}, {idx_tag})"
        if flipped:
            lbl += " *"

        parts.append(
            f'<text x="{pad_l - 8}" y="{cy + 3:.1f}" text-anchor="end" font-size="9.5" '
            f'font-weight="{"600" if flipped else "400"}" fill="{SLATE_DARK if flipped else SLATE_TEXT}">{_esc(lbl)}</text>'
        )

        # Nominal bar (top)
        bx_nom = min(x0, x_pos(nom))
        bw_nom = abs(x_pos(nom) - x0)
        parts.append(f'<rect x="{bx_nom:.1f}" y="{cy - bar_h - 1:.1f}" width="{bw_nom:.1f}" height="{bar_h:.1f}" fill="{SLATE_BAR}" rx="1"/>')

        # Real sector CPI bar (bottom)
        real_col = AMBER if real_s > 0 else TEAL
        bx_real = min(x0, x_pos(real_s))
        bw_real = abs(x_pos(real_s) - x0)
        parts.append(f'<rect x="{bx_real:.1f}" y="{cy + 1:.1f}" width="{bw_real:.1f}" height="{bar_h:.1f}" fill="{real_col}" rx="1"/>')

        val_x = x_pos(real_s) + (5 if real_s >= 0 else -5)
        anchor = "start" if real_s >= 0 else "end"
        parts.append(f'<text x="{val_x:.1f}" y="{cy + bar_h + 0.5:.1f}" text-anchor="{anchor}" font-size="9" font-weight="600" fill="{real_col}">{real_s:+.1f}%</text>')

    # Legend
    parts.append(f'<rect x="52" y="12" width="10" height="8" fill="{SLATE_BAR}" rx="1"/>')
    parts.append(f'<text x="67" y="20" font-size="9.5" fill="{SLATE_TEXT}">Nominal intensity chg (kg/$1k)</text>')
    parts.append(f'<rect x="255" y="12" width="10" height="8" fill="{AMBER}" rx="1"/>')
    parts.append(f'<text x="270" y="20" font-size="9.5" fill="{SLATE_TEXT}">After Sector CPI: rose (* sign-flipped)</text>')
    parts.append(f'<rect x="492" y="12" width="10" height="8" fill="{TEAL}" rx="1"/>')
    parts.append(f'<text x="507" y="20" font-size="9.5" fill="{SLATE_TEXT}">After Sector CPI: cut</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_fig3_margins_and_mrf(composite: Mapping[str, Any]) -> str:
    """Fig 3: Two-panel chart: 5-tier FY2025 EBIT Margin vs ROIC (L) and NERC MRF resale vs sorting cost (R)."""
    margins = composite["externality_ledger"]["value_chain_margins"]
    mrf = composite["mrf_macro_correlations"]
    qs = mrf["quarters"]
    proc_cost = float(mrf["processing_cost_benchmark_usd_per_ton"])

    w, h = 720, 300
    parts = [_svg_open(w, h, "FY2025 value chain operating margin vs ROIC and quarterly NERC MRF net bale value")]

    # Left panel: 5-tier EBIT margin vs ROIC
    lp_l, tp, bp = 40, 44, 240
    lw = 330
    labels_short = {
        "National Waste & Landfill Giants (WM, RSG, WCN)": ("Big-3", "Waste"),
        "Branded CPGs (ex-Retail)": ("Brand", "CPGs"),
        "Packaging Converters": ("Converters", ""),
        "General Retailers (WMT, TGT)": ("Retailers", ""),
        "Northeast MRF-Exposed Roll-Up (CWST, n=1)": ("CWST", "(n=1)"),
    }
    y_max_l = 22.0
    parts.append(f'<text x="{lp_l}" y="18" font-size="10.2" font-weight="600" fill="{SLATE_DARK}">A. FY2025 Median EBIT Margin vs. ROIC (SEC 10-K)</text>')
    parts.append(f'<rect x="{lp_l}" y="27" width="9" height="7" fill="{SLATE_MUTED}" rx="1"/>')
    parts.append(f'<text x="{lp_l + 13}" y="34" font-size="8.5" fill="{SLATE_TEXT}">EBIT Margin (%)</text>')
    parts.append(f'<rect x="{lp_l + 96}" y="27" width="9" height="7" fill="{TEAL}" rx="1"/>')
    parts.append(f'<text x="{lp_l + 109}" y="34" font-size="8.5" fill="{SLATE_TEXT}">ROIC (%)</text>')

    for tick in (0, 5, 10, 15, 20):
        yy = bp - (tick / y_max_l) * (bp - tp)
        parts.append(f'<line x1="{lp_l}" y1="{yy:.1f}" x2="{lp_l + lw}" y2="{yy:.1f}" stroke="{GRID_COLOR}" stroke-width="1"/>')
        parts.append(f'<text x="{lp_l - 6}" y="{yy + 3:.1f}" text-anchor="end" font-size="9" fill="{SLATE_MUTED}">{tick}%</text>')

    slot = lw / len(margins)
    bw = slot * 0.34
    for i, item in enumerate(margins):
        ebit = float(item["median_op_margin_pct"])
        roic = float(item.get("median_roic_pct") or 0.0)
        cx = lp_l + i * slot + slot * 0.5
        ebit_h = (ebit / y_max_l) * (bp - tp)
        roic_h = (roic / y_max_l) * (bp - tp)
        is_cwst = "CWST" in item["layer"]
        roic_col = AMBER if is_cwst else TEAL

        parts.append(f'<rect x="{cx - bw - 1:.1f}" y="{bp - ebit_h:.1f}" width="{bw:.1f}" height="{ebit_h:.1f}" fill="{SLATE_MUTED}" rx="1"/>')
        parts.append(f'<text x="{cx - bw / 2 - 1:.1f}" y="{bp - ebit_h - 3.5:.1f}" text-anchor="middle" font-size="8" font-weight="600" fill="{SLATE_TEXT}">{fmt_half_up(ebit, 1)}</text>')

        parts.append(f'<rect x="{cx + 1:.1f}" y="{bp - roic_h:.1f}" width="{bw:.1f}" height="{roic_h:.1f}" fill="{roic_col}" rx="1"/>')
        parts.append(f'<text x="{cx + bw / 2 + 1:.1f}" y="{bp - roic_h - 3.5:.1f}" text-anchor="middle" font-size="8" font-weight="600" fill="{roic_col}">{fmt_half_up(roic, 1)}</text>')

        l1, l2 = labels_short.get(item["layer"], (item["layer"], ""))
        parts.append(f'<text x="{cx:.1f}" y="{bp + 14}" text-anchor="middle" font-size="8.5" font-weight="600" fill="{SLATE_TEXT}">{_esc(l1)}</text>')
        if l2:
            parts.append(f'<text x="{cx:.1f}" y="{bp + 24}" text-anchor="middle" font-size="8" fill="{SLATE_MUTED}">{_esc(l2)}</text>')

    # Right panel: NERC MRF net bale value
    rp_l, rp_r = 418, 704
    rw = rp_r - rp_l
    y_max_r = 200.0
    parts.append(f'<text x="{rp_l}" y="18" font-size="10.2" font-weight="600" fill="{SLATE_DARK}">B. NERC MRF Net Bale Revenue vs. Cost (n={len(qs)})</text>')
    for tick in (0, 50, 100, 150, 200):
        yy = bp - (tick / y_max_r) * (bp - tp)
        parts.append(f'<line x1="{rp_l}" y1="{yy:.1f}" x2="{rp_r}" y2="{yy:.1f}" stroke="{GRID_COLOR}" stroke-width="1"/>')
        parts.append(f'<text x="{rp_l - 6}" y="{yy + 3:.1f}" text-anchor="end" font-size="9" fill="{SLATE_MUTED}">${tick}</text>')

    def rx(idx: int) -> float:
        return rp_l + 8 + (idx / max(1, len(qs) - 1)) * (rw - 16)

    def ry(v: float) -> float:
        return bp - (v / y_max_r) * (bp - tp)

    # Cost threshold line
    y_cost = ry(proc_cost)
    parts.append(f'<line x1="{rp_l}" y1="{y_cost:.1f}" x2="{rp_r}" y2="{y_cost:.1f}" stroke="{AMBER}" stroke-width="1.4" stroke-dasharray="4,3"/>')
    parts.append(f'<text x="{rp_r - 2}" y="{y_cost - 6:.1f}" text-anchor="end" font-size="8.2" font-weight="600" fill="{AMBER}">${proc_cost:.2f}/t cost (flat)</text>')

    # Break between 2022-Q3 (idx 6) and 2024-Q1 (idx 7) because 2023 is omitted
    pre_pts = " ".join(f"{rx(i):.1f},{ry(float(qs[i]['with_residuals_usd_per_ton'])):.1f}" for i in range(7))
    post_pts = " ".join(f"{rx(i):.1f},{ry(float(qs[i]['with_residuals_usd_per_ton'])):.1f}" for i in range(7, len(qs)))
    gap_pts = f"{rx(6):.1f},{ry(float(qs[6]['with_residuals_usd_per_ton'])):.1f} {rx(7):.1f},{ry(float(qs[7]['with_residuals_usd_per_ton'])):.1f}"
    parts.append(f'<polyline fill="none" stroke="{TEAL}" stroke-width="2.2" points="{pre_pts}"/>')
    parts.append(f'<polyline fill="none" stroke="{SLATE_LIGHT}" stroke-width="1.5" stroke-dasharray="2,3" points="{gap_pts}"/>')
    parts.append(f'<polyline fill="none" stroke="{TEAL}" stroke-width="2.2" points="{post_pts}"/>')

    for i, q in enumerate(qs):
        xx = rx(i)
        yy = ry(float(q["with_residuals_usd_per_ton"]))
        parts.append(f'<circle cx="{xx:.1f}" cy="{yy:.1f}" r="2.8" fill="{TEAL}"/>')
        if i in (0, 4, 7, 11):
            parts.append(f'<text x="{xx:.1f}" y="{bp + 16}" text-anchor="middle" font-size="8.5" fill="{SLATE_TEXT}">{_esc(q["quarter"])}</text>')

    # Annotate peak and latest
    parts.append(f'<text x="{rx(4) + 7:.1f}" y="{ry(float(qs[4]["with_residuals_usd_per_ton"])) + 3:.1f}" text-anchor="start" font-size="9" font-weight="600" fill="{TEAL}">Peak ${qs[4]["with_residuals_usd_per_ton"]:.0f}/t</text>')
    parts.append(f'<text x="{rx(11) - 4:.1f}" y="{ry(float(qs[11]["with_residuals_usd_per_ton"])) + 14:.1f}" text-anchor="end" font-size="9" font-weight="600" fill="{AMBER}">Q4 25: ${qs[11]["with_residuals_usd_per_ton"]:.2f}/t</text>')
    parts.append(f'<text x="{(rx(6) + rx(7)) / 2:.1f}" y="{bp - 6}" text-anchor="middle" font-size="8" fill="{SLATE_MUTED}">2023 omitted</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_fig4_carbon_leverage(composite: Mapping[str, Any]) -> str:
    """Fig 4: Curbside Landfill Weight Share vs. Missed WARM v16 Carbon Savings Share."""
    streams = [
        s
        for s in composite["pigouvian_and_bale_ratios"]["stream_carbon_leverage"]
        if s.get("carbon_opp_share_pct") is not None
    ]
    w, h = 720, 295
    pad_l, pad_r, pad_t, pad_b = 52, 24, 42, 48
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    y_max = 60.0

    def y_pos(v: float) -> float:
        return pad_t + ph - (v / y_max) * ph

    parts = [_svg_open(w, h, "Curbside landfill weight share versus missed climate savings share across 5 EPA materials")]
    for tick in (0, 15, 30, 45, 60):
        yy = y_pos(tick)
        parts.append(f'<line x1="{pad_l}" y1="{yy:.1f}" x2="{w - pad_r}" y2="{yy:.1f}" stroke="{GRID_COLOR}" stroke-width="1"/>')
        parts.append(f'<text x="{pad_l - 8}" y="{yy + 3:.1f}" text-anchor="end" font-size="9.5" fill="{SLATE_MUTED}">{tick}%</text>')

    slot = pw / len(streams)
    bw = slot * 0.28
    for i, s in enumerate(streams):
        cx = pad_l + i * slot + slot * 0.5
        m_pct = float(s["modeled_curbside_mass_share_pct"])
        c_pct = float(s["carbon_opp_share_pct"])
        lev = float(s["carbon_to_mass_leverage"])

        mh = (m_pct / y_max) * ph
        ch = (c_pct / y_max) * ph
        parts.append(f'<rect x="{cx - bw - 2:.1f}" y="{pad_t + ph - mh:.1f}" width="{bw:.1f}" height="{mh:.1f}" fill="{SLATE_BAR}" rx="1.5"/>')
        parts.append(f'<text x="{cx - bw / 2 - 2:.1f}" y="{pad_t + ph - mh - 4:.1f}" text-anchor="middle" font-size="8.5" fill="{SLATE_MUTED}">{m_pct:.1f}%</text>')

        col = TEAL if lev >= 1.0 else AMBER
        parts.append(f'<rect x="{cx + 2:.1f}" y="{pad_t + ph - ch:.1f}" width="{bw:.1f}" height="{ch:.1f}" fill="{col}" rx="1.5"/>')
        parts.append(f'<text x="{cx + bw / 2 + 2:.1f}" y="{pad_t + ph - ch - 4:.1f}" text-anchor="middle" font-size="8.5" font-weight="600" fill="{col}">{c_pct:.1f}%</text>')

        short = s["stream"].replace(" (C&P)", "")
        parts.append(f'<text x="{cx:.1f}" y="{pad_t + ph + 15}" text-anchor="middle" font-size="9.5" font-weight="600" fill="{SLATE_TEXT}">{_esc(short)}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{pad_t + ph + 28}" text-anchor="middle" font-size="8.5" fill="{col}">({lev:.2f}x leverage)</text>')

    parts.append(f'<rect x="{pad_l}" y="12" width="10" height="8" fill="{SLATE_BAR}" rx="1"/>')
    parts.append(f'<text x="{pad_l + 15}" y="20" font-size="9.5" fill="{SLATE_TEXT}">Share of curbside landfill tonnage (23.4M st)</text>')
    parts.append(f'<rect x="{pad_l + 275}" y="12" width="10" height="8" fill="{TEAL}" rx="1"/>')
    parts.append(f'<text x="{pad_l + 290}" y="20" font-size="9.5" fill="{SLATE_TEXT}">Share of missed WARM v16 carbon savings (>=1.0x teal, &lt;1.0x amber)</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_fig5_deposit_return(policy: Mapping[str, Any], composite: Mapping[str, Any]) -> str:
    """Fig 5: 2025 US Bottle Bill Redemption Rates vs. Non-Deposit and 10c Benchmarks."""
    states = sorted(
        [s for s in policy["us_deposit_systems"]["states"] if s.get("rate_2025_pct") is not None],
        key=lambda r: float(r["rate_2025_pct"]),
        reverse=True,
    )
    dep = composite["policy_incentives"]["deposit_vs_non_deposit"]
    non_dep = float(dep["non_deposit_avg_pct"])
    ten_ex_ct = float(dep["ten_cent_ex_ct_avg_2025_pct"])

    w, h = 720, 320
    pad_l, pad_r, pad_t, pad_b = 148, 42, 48, 34
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b

    def x_pos(pct: float) -> float:
        return pad_l + (pct / 100.0) * pw

    parts = [_svg_open(w, h, "2025 beverage container redemption rates across 9 reporting US bottle bill states")]

    for tick in (0, 20, 40, 60, 80, 100):
        xx = x_pos(tick)
        parts.append(f'<line x1="{xx:.1f}" y1="{pad_t}" x2="{xx:.1f}" y2="{pad_t + ph}" stroke="{GRID_COLOR}" stroke-width="1"/>')
        parts.append(f'<text x="{xx:.1f}" y="{pad_t + ph + 16}" text-anchor="middle" font-size="9.5" fill="{SLATE_MUTED}">{tick}%</text>')

    row_h = ph / len(states)
    bh = row_h * 0.58
    for i, s in enumerate(states):
        cy = pad_t + i * row_h + row_h * 0.5
        rate = float(s["rate_2025_pct"])
        cents = int(s["deposit_cents"])
        col = TEAL if cents >= 10 else SLATE_MUTED
        lbl = f"{s['state_name']} ({cents}c)" + (" *" if s["state_abbr"] == "CT" else "")
        parts.append(f'<text x="{pad_l - 8}" y="{cy + 3.5:.1f}" text-anchor="end" font-size="10" fill="{SLATE_TEXT}">{_esc(lbl)}</text>')
        bw = x_pos(rate) - pad_l
        parts.append(f'<rect x="{pad_l}" y="{cy - bh / 2:.1f}" width="{bw:.1f}" height="{bh:.1f}" fill="{col}" rx="1.5"/>')
        parts.append(f'<text x="{x_pos(rate) + 6:.1f}" y="{cy + 3.5:.1f}" font-size="9.5" font-weight="600" fill="{col}">{rate:.0f}%</text>')

    # Reference vertical lines
    x_non = x_pos(non_dep)
    x_ten = x_pos(ten_ex_ct)
    parts.append(f'<line x1="{x_non:.1f}" y1="{pad_t}" x2="{x_non:.1f}" y2="{pad_t + ph}" stroke="{AMBER}" stroke-width="1.5" stroke-dasharray="4,3"/>')
    parts.append(f'<text x="{x_non:.1f}" y="{pad_t - 6}" text-anchor="middle" font-size="9" font-weight="600" fill="{AMBER}">No-deposit US avg: {non_dep:.0f}%</text>')

    parts.append(f'<line x1="{x_ten:.1f}" y1="{pad_t}" x2="{x_ten:.1f}" y2="{pad_t + ph}" stroke="{TEAL}" stroke-width="1.4" stroke-dasharray="4,3"/>')
    parts.append(f'<text x="{x_ten:.1f}" y="{pad_t - 6}" text-anchor="middle" font-size="9" font-weight="600" fill="{TEAL}">10c Ex-CT avg: {ten_ex_ct:.1f}%</text>')

    # Legend top-left
    parts.append(f'<rect x="14" y="12" width="10" height="8" fill="{TEAL}" rx="1"/>')
    parts.append(f'<text x="29" y="20" font-size="9.5" fill="{SLATE_TEXT}">10-cent states</text>')
    parts.append(f'<rect x="14" y="25" width="10" height="8" fill="{SLATE_MUTED}" rx="1"/>')
    parts.append(f'<text x="29" y="33" font-size="9.5" fill="{SLATE_TEXT}">5-cent states (IA omitted)</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def build_fig6_epr_polymer_rates(caa_schedules: Mapping[str, Any]) -> str:
    """Fig 6: 2027 CAA Statutory Producer Fee Rates Across Selected Canonical Packaging Formats."""
    canon = caa_schedules["cross_state_canonical_formats"]
    keep = {
        "Aluminum Cans",
        "Corrugated Cardboard",
        "Uncoated Molded Fiber",
        "Clear PET Bottles (#1)",
        "PE Flexible Film (#2/#4)",
        "Multi-Layer Laminate Pouches",
        "EPS Foam Packaging (#6)",
        "Compostable Plastic (PLA Rigid, ASTM D6400)",
    }
    short_fmt = {
        "Multi-Layer Laminate Pouches": "Multi-Layer Laminates",
        "Compostable Plastic (PLA Rigid, ASTM D6400)": "Compostable PLA (Rigid)",
        "EPS Foam Packaging (#6)": "EPS Foam (#6)",
        "Clear PET Bottles (#1)": "Clear PET Bottles (#1)",
        "PE Flexible Film (#2/#4)": "PE Flexible Film (#2/#4)",
    }
    rows = [r for r in canon if r["format"] in keep]

    w, h = 720, 360
    pad_l, pad_r, pad_t, pad_b = 175, 42, 42, 34
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    x_min, x_max = -0.20, 2.25

    def x_pos(v: float) -> float:
        return pad_l + ((v - x_min) / (x_max - x_min)) * pw

    x0 = x_pos(0.0)
    parts = [_svg_open(w, h, "Official 2027 CAA statutory EPR producer fees across 8 packaging formats")]

    for tick in (-0.2, 0.0, 0.5, 1.0, 1.5, 2.0):
        xx = x_pos(tick)
        stroke = SLATE_MUTED if tick == 0 else GRID_COLOR
        sw = 1.2 if tick == 0 else 1.0
        parts.append(f'<line x1="{xx:.1f}" y1="{pad_t}" x2="{xx:.1f}" y2="{pad_t + ph}" stroke="{stroke}" stroke-width="{sw}"/>')
        lbl = f"-${abs(tick):.1f}" if tick < 0 else f"${tick:.1f}"
        parts.append(f'<text x="{xx:.1f}" y="{pad_t + ph + 16}" text-anchor="middle" font-size="9.5" fill="{SLATE_MUTED}">{lbl}/lb</text>')

    series_meta: List[Tuple[str, str, str]] = [
        ("ca_2027_all_in", "CA 2027 All-In", TEAL),
        ("co_2027_final", "CO 2027 Final", AMBER),
        ("or_2027_base", "OR 2027 Base", SLATE_LIGHT),
        ("or_2027_final", "OR 2027 Final", SLATE_DARK),
    ]

    row_h = ph / len(rows)
    bar_h = (row_h * 0.72) / 4.0
    for i, r in enumerate(rows):
        top_y = pad_t + i * row_h + row_h * 0.14
        mid_y = pad_t + i * row_h + row_h * 0.54
        flabel = short_fmt.get(r["format"], r["format"])
        parts.append(f'<text x="{pad_l - 8}" y="{mid_y:.1f}" text-anchor="end" font-size="9.5" fill="{SLATE_TEXT}">{_esc(flabel)}</text>')

        for j, (field, _, col) in enumerate(series_meta):
            val = float(r[field])
            yy = top_y + j * bar_h
            bx = min(x0, x_pos(val))
            bw = max(1.5, abs(x_pos(val) - x0))
            parts.append(f'<rect x="{bx:.1f}" y="{yy:.1f}" width="{bw:.1f}" height="{max(2.0, bar_h - 1):.1f}" fill="{col}" rx="1"/>')

        # Annotate max bar value cleanly at far right of each group
        max_val = max(float(r[f]) for f, _, _ in series_meta)
        parts.append(f'<text x="{x_pos(max_val) + 5:.1f}" y="{mid_y:.1f}" font-size="8.5" fill="{SLATE_MUTED}">max ${max_val:.2f}</text>')

    # Legend
    lx = pad_l
    for idx, (_, label, col) in enumerate(series_meta):
        ox = lx + idx * 126
        parts.append(f'<rect x="{ox}" y="12" width="10" height="8" fill="{col}" rx="1"/>')
        parts.append(f'<text x="{ox + 14}" y="20" font-size="9.5" fill="{SLATE_TEXT}">{label}</text>')

    parts.append("</svg>")
    return "\n".join(parts)


def generate_all_svg_figures() -> Dict[str, str]:
    """Build all 6 paper SVGs directly from committed JSON files."""
    composite = _load_real("composite_metrics.json")
    policy = _load_real("political_economy.json")
    caa_schedules = _load_real("caa_epr_schedules.json")
    return {
        "fig1_macro_split": build_fig1_macro_split(composite),
        "fig2_cpg_cpi_decoupling": build_fig2_cpg_cpi_decoupling(composite),
        "fig3_margins_and_mrf": build_fig3_margins_and_mrf(composite),
        "fig4_carbon_leverage": build_fig4_carbon_leverage(composite),
        "fig5_deposit_return": build_fig5_deposit_return(policy, composite),
        "fig6_epr_polymer_rates": build_fig6_epr_polymer_rates(caa_schedules),
    }


if __name__ == "__main__":
    figs = generate_all_svg_figures()
    for name, svg in figs.items():
        assert "\u2014" not in svg, f"Em dash found in {name}"
        print(f"Generated SVG {name}: {len(svg)} bytes")
