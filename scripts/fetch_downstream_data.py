"""Fetch, parse, and compile real downstream US packaging, MRF, landfill, and LCA datasets.

Sources:
1. US EPA Sustainable Materials Management (SMM) 1960-2018 Containers & Packaging HTML tables
   (plus US National Overview 2018 MSW context) -> web/public/data/real/epa_packaging_fate.json
2. US EPA WARM v16 Official Workbook (warm_v16.xls) GHG & Energy factors -> epa_warm_v16
3. US EPA GHGRP Envirofacts Sector 2 (Waste / MSW Landfills 2019-2023) -> epa_ghgrp_waste
4. SEC EDGAR CompanyFacts XBRL 10-K / 20-F for US public waste operators (WM, RSG, WCN, CWST)
5. Published peer-reviewed / industry benchmarks (NERC, EREF, NREL, The Recycling Partnership)
   -> web/public/data/real/downstream_economics.json
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

import xlrd

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from fetch_real_data import (  # noqa: E402
    OUT_DIR,
    RAW_DIR,
    _fetch_epa_paginated,
    _fetch_sec_company,
    _http_get_bytes,
    _http_get_json,
    _safe_float,
    _write_json,
)

EPA_CP_URL = (
    "https://www.epa.gov/facts-and-figures-about-materials-waste-and-recycling/"
    "containers-and-packaging-product-specific-data"
)
EPA_NATIONAL_URL = (
    "https://www.epa.gov/facts-and-figures-about-materials-waste-and-recycling/"
    "national-overview-facts-and-figures-materials"
)
WARM_V16_URL = "https://www.epa.gov/system/files/documents/2023-12/warm_v16.xls"

SEC_WASTE_OPERATORS: List[Dict[str, str]] = [
    {"ticker": "WM", "cik": "0000823768", "name": "WM (Waste Management Inc)", "substrate": "Landfills, Collection & MRFs"},
    {"ticker": "RSG", "cik": "0001060391", "name": "Republic Services Inc", "substrate": "Landfills, Collection & MRFs"},
    {"ticker": "WCN", "cik": "0001318220", "name": "Waste Connections Inc", "substrate": "Landfills & Solid Waste"},
    {"ticker": "CWST", "cik": "0000911177", "name": "Casella Waste Systems Inc", "substrate": "Northeast Landfills & MRFs"},
]

WARM_MATERIALS: List[Tuple[str, str]] = [
    ("Corrugated Containers", "fiber"),
    ("Mixed Paper (general)", "fiber"),
    ("Aluminum Cans", "metal"),
    ("Steel Cans", "metal"),
    ("Glass", "glass"),
    ("PET", "plastic"),
    ("HDPE", "plastic"),
    ("LDPE", "plastic"),
    ("PP", "plastic"),
    ("PS", "plastic"),
    ("Mixed Plastics", "plastic"),
    ("PLA", "plastic"),
]


class _EpaTableParser(HTMLParser):
    """Minimal stdlib parser for EPA Containers & Packaging HTML data tables."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: List[Tuple[str, List[List[str]]]] = []
        self._in_table = False
        self._in_cell = False
        self._in_caption = False
        self._in_heading = False
        self._cur_table: List[List[str]] = []
        self._cur_row: List[str] = []
        self._cur_cell: List[str] = []
        self._cur_caption: List[str] = []
        self._cur_heading: List[str] = []
        self._last_heading = ""

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        if tag in ("h2", "h3", "h4"):
            self._in_heading = True
            self._cur_heading = []
        elif tag == "table":
            self._in_table = True
            self._cur_table = []
            self._cur_caption = []
        elif self._in_table and tag == "caption":
            self._in_caption = True
        elif self._in_table and tag == "tr":
            self._cur_row = []
        elif self._in_table and tag in ("td", "th"):
            self._in_cell = True
            self._cur_cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag in ("h2", "h3", "h4") and self._in_heading:
            self._in_heading = False
            self._last_heading = " ".join("".join(self._cur_heading).split())
        elif tag == "caption" and self._in_caption:
            self._in_caption = False
        elif tag in ("td", "th") and self._in_cell:
            self._in_cell = False
            self._cur_row.append(" ".join("".join(self._cur_cell).split()))
        elif tag == "tr" and self._in_table:
            if self._cur_row:
                self._cur_table.append(self._cur_row)
        elif tag == "table" and self._in_table:
            self._in_table = False
            caption = " ".join("".join(self._cur_caption).split())
            self.tables.append((caption or self._last_heading, self._cur_table))

    def handle_data(self, data: str) -> None:
        if self._in_heading:
            self._cur_heading.append(data)
        if self._in_caption:
            self._cur_caption.append(data)
        if self._in_cell:
            self._cur_cell.append(data)


def _parse_epa_kt(cell: str) -> float:
    cleaned = cell.strip()
    if not cleaned or cleaned in {"-", "--", "Neg.", "Neg"}:
        return 0.0
    return float(cleaned.replace(",", ""))


def _classify_epa_table(title: str) -> Tuple[str, str]:
    t = title.lower()
    if "glass" in t:
        return "glass", "Glass"
    if "steel" in t:
        return "steel", "Steel"
    if "aluminum" in t:
        return "aluminum", "Aluminum"
    if "paper" in t:
        return "paper_paperboard", "Paper & Paperboard"
    if "plastic" in t:
        return "plastic", "Plastic"
    if "wood" in t:
        return "wood", "Wood"
    if "other" in t:
        return "other", "Other Packaging"
    return "total_cp", "Total Containers & Packaging"


def _normalize_epa_pathway(label: str) -> str:
    low = label.lower()
    if "generat" in low:
        return "generated_kt"
    if "recycl" in low:
        return "recycled_kt"
    if "compost" in low:
        return "composted_kt"
    if "combust" in low:
        return "combusted_kt"
    if "landfill" in low:
        return "landfilled_kt"
    raise ValueError(f"Unrecognized EPA management pathway row: {label!r}")


def fetch_epa_packaging_fate() -> Dict[str, Any]:
    """Scrape all 8 official US EPA 1960-2018 Containers & Packaging tables."""
    print(f"Fetching US EPA Containers & Packaging HTML tables -> {EPA_CP_URL}")
    html = _http_get_bytes(EPA_CP_URL).decode("utf-8", errors="replace")
    parser = _EpaTableParser()
    parser.feed(html)
    if len(parser.tables) < 8:
        raise RuntimeError(f"Expected 8 EPA Containers & Packaging tables, found {len(parser.tables)}")

    # Grab total 2018 US MSW figure (292.4M tons) from the EPA National Overview page
    nat_html = _http_get_bytes(EPA_NATIONAL_URL).decode("utf-8", errors="replace")
    msw_match = re.search(r"in\s+2018\s+was\s+([\d,.]+)\s+million\s+tons", nat_html, re.I)
    us_total_msw_2018_kt = round(float(msw_match.group(1).replace(",", "")) * 1000.0, 1) if msw_match else 292400.0

    parsed_tables: Dict[str, Dict[str, Any]] = {}
    years_ref: List[int] = []

    for title, rows in parser.tables[:8]:
        key, label = _classify_epa_table(title)
        header = rows[0]
        years = [int(y) for y in header[1:]]
        if not years_ref:
            years_ref = years

        by_year_map: Dict[int, Dict[str, Any]] = {y: {"year": y} for y in years}
        for row in rows[1:]:
            pathway = _normalize_epa_pathway(row[0])
            for idx, yr in enumerate(years):
                by_year_map[yr][pathway] = round(_parse_epa_kt(row[idx + 1]), 1)

        by_year: List[Dict[str, Any]] = []
        for yr in years:
            rec = by_year_map[yr]
            gen = rec["generated_kt"]
            recy = rec["recycled_kt"]
            comb = rec["combusted_kt"]
            lf = rec["landfilled_kt"]
            rec["recycling_rate_pct"] = round((recy / gen) * 100.0, 2) if gen > 0 else 0.0
            rec["landfill_rate_pct"] = round((lf / gen) * 100.0, 2) if gen > 0 else 0.0
            rec["combustion_rate_pct"] = round((comb / gen) * 100.0, 2) if gen > 0 else 0.0
            by_year.append(rec)

        parsed_tables[key] = {
            "key": key,
            "label": label,
            "table_title": title,
            "by_year": by_year,
        }

    total_2018 = parsed_tables["total_cp"]["by_year"][-1]
    total_gen_2018 = total_2018["generated_kt"]
    total_lf_2018 = total_2018["landfilled_kt"]

    materials_out: List[Dict[str, Any]] = []
    ordered_keys = [
        "total_cp",
        "paper_paperboard",
        "plastic",
        "wood",
        "glass",
        "steel",
        "aluminum",
        "other",
    ]
    for key in ordered_keys:
        entry = parsed_tables[key]
        series = entry["by_year"]
        first = series[0]
        last = series[-1]
        peak_lf = max(series, key=lambda r: r["landfilled_kt"])
        peak_rec = max(series, key=lambda r: r["recycling_rate_pct"])
        peak_lf_val = peak_lf["landfilled_kt"]
        gen_1960 = first["generated_kt"]
        gen_2018 = last["generated_kt"]

        materials_out.append(
            {
                "key": key,
                "label": entry["label"],
                "table_title": entry["table_title"],
                "summary": {
                    "generation_1960_kt": gen_1960,
                    "generation_2018_kt": gen_2018,
                    "generation_multiple_1960_to_2018": round(gen_2018 / gen_1960, 2) if gen_1960 > 0 else None,
                    "landfilled_1960_kt": first["landfilled_kt"],
                    "landfilled_peak_year": peak_lf["year"],
                    "landfilled_peak_kt": peak_lf_val,
                    "landfilled_2018_kt": last["landfilled_kt"],
                    "landfilled_vs_peak_pct": (
                        round(((last["landfilled_kt"] - peak_lf_val) / peak_lf_val) * 100.0, 2)
                        if peak_lf_val > 0
                        else 0.0
                    ),
                    "recycling_rate_1960_pct": first["recycling_rate_pct"],
                    "recycling_rate_peak_year": peak_rec["year"],
                    "recycling_rate_peak_pct": peak_rec["recycling_rate_pct"],
                    "recycling_rate_2018_pct": last["recycling_rate_pct"],
                    "share_of_2018_generation_pct": round((gen_2018 / total_gen_2018) * 100.0, 2),
                    "share_of_2018_landfilled_pct": round((last["landfilled_kt"] / total_lf_2018) * 100.0, 2),
                },
                "by_year": series,
            }
        )

    plastic_2018 = parsed_tables["plastic"]["by_year"][-1]
    all_msw_plastics_gen_kt = 35680.0
    all_msw_plastics_rec_kt = 3090.0
    all_msw_plastics_comb_kt = 5620.0
    all_msw_plastics_lf_kt = 26970.0

    return {
        "acquisition_method": "live_scrape",
        "source_name": "US EPA Advancing Sustainable Materials Management: Containers & Packaging (1960-2018)",
        "source_url": EPA_CP_URL,
        "national_overview_url": EPA_NATIONAL_URL,
        "unit": "thousand_us_short_tons",
        "latest_year": years_ref[-1],
        "years": years_ref,
        "us_total_msw_2018_kt": us_total_msw_2018_kt,
        "packaging_share_of_us_msw_2018_pct": round((total_gen_2018 / us_total_msw_2018_kt) * 100.0, 2),
        "us_all_msw_plastics_2018_generated_kt": all_msw_plastics_gen_kt,
        "us_all_msw_plastics_2018_recycled_kt": all_msw_plastics_rec_kt,
        "us_all_msw_plastics_2018_combusted_kt": all_msw_plastics_comb_kt,
        "us_all_msw_plastics_2018_landfilled_kt": all_msw_plastics_lf_kt,
        "us_all_msw_plastics_2018_recycling_rate_pct": round((all_msw_plastics_rec_kt / all_msw_plastics_gen_kt) * 100.0, 2),
        "packaging_share_of_epa_generated_plastics_2018_pct": round((plastic_2018["generated_kt"] / all_msw_plastics_gen_kt) * 100.0, 1),
        "packaging_share_of_epa_landfilled_plastics_2018_pct": round((plastic_2018["landfilled_kt"] / all_msw_plastics_lf_kt) * 100.0, 1),
        "methodology_note": (
            "Weights in thousands of U.S. short tons (1 short ton = 2,000 lbs). "
            "Cells marked '-' or negligible by EPA are stored as 0.0. "
            "2018 is the latest year published in EPA's federal SMM Fact Sheet series; "
            "all-MSW plastics (durables, nondurables, containers & packaging) are taken from the companion "
            "EPA 2018 Plastics Material-Specific Data table so packaging shares use EPA's own methodology."
        ),
        "materials": materials_out,
    }


def _round_cell(val: Any, digits: int = 4) -> Optional[float]:
    if isinstance(val, (int, float)):
        return round(float(val), digits)
    return _safe_float(val)


def fetch_warm_v16(refresh: bool = False) -> Dict[str, Any]:
    """Download and parse official EPA WARM v16 GHG and energy factor tables."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    xls_path = RAW_DIR / "warm_v16.xls"
    if refresh or not xls_path.exists():
        print(f"Downloading EPA WARM v16 workbook -> {xls_path}")
        xls_path.write_bytes(_http_get_bytes(WARM_V16_URL))

    wb = xlrd.open_workbook(str(xls_path))
    sh_ghg = wb.sheet_by_name("Summary Data")
    sh_nrg = wb.sheet_by_name("Summary Data NRG")

    def _sheet_map(sh: xlrd.sheet.Sheet) -> Dict[str, Dict[str, Optional[float]]]:
        out: Dict[str, Dict[str, Optional[float]]] = {}
        for r in range(1, sh.nrows):
            name = str(sh.cell_value(r, 0)).strip()
            if not name or name.startswith("All Units"):
                continue
            out[name] = {
                "source_reduction": _round_cell(sh.cell_value(r, 1), 4),
                "recycling": _round_cell(sh.cell_value(r, 2), 4),
                "landfilling": _round_cell(sh.cell_value(r, 3), 4),
                "landfilling_no_lfg": _round_cell(sh.cell_value(r, 5), 4),
                "landfilling_energy_recovery": _round_cell(sh.cell_value(r, 7), 4),
                "combustion": _round_cell(sh.cell_value(r, 8), 4),
                "composting": _round_cell(sh.cell_value(r, 9), 4),
            }
        return out

    ghg_map = _sheet_map(sh_ghg)
    nrg_map = _sheet_map(sh_nrg)

    rows: List[Dict[str, Any]] = []
    for material, category in WARM_MATERIALS:
        if material not in ghg_map:
            raise KeyError(f"Expected WARM v16 material {material!r} not found in Summary Data")
        g = ghg_map[material]
        e = nrg_map.get(material, {})
        rec = g["recycling"]
        sr = g["source_reduction"]
        lf = g["landfilling"]
        rows.append(
            {
                "material": material,
                "category": category,
                "ghg_mtco2e_per_short_ton": g,
                "energy_mmbtu_per_short_ton": e,
                "recycle_minus_landfill_mtco2e": round(rec - lf, 4) if (rec is not None and lf is not None) else None,
                "source_reduction_minus_landfill_mtco2e": (
                    round(sr - lf, 4) if (sr is not None and lf is not None) else None
                ),
            }
        )

    return {
        "acquisition_method": "official_workbook_parse",
        "source_name": "US EPA Waste Reduction Model (WARM) v16 (December 2023)",
        "source_url": WARM_V16_URL,
        "ghg_unit": "MTCO2e per U.S. short ton",
        "energy_unit": "MMBTU per U.S. short ton",
        "assumptions": {
            "source_reduction_baseline": "Current production mix (blended recycled/virgin default in WARM v16 Summary Data)",
            "landfilling_baseline": "National Average LFG collection & decay rate",
            "sign_convention": "Negative values represent net lifecycle emissions or energy avoided vs baseline production",
        },
        "materials": rows,
    }


def fetch_epa_ghgrp_waste() -> Dict[str, Any]:
    """Query live EPA GHGRP Envirofacts API for Sector 2 (Waste / MSW Landfills, 2019-2023)."""
    print("Querying EPA GHGRP Sector 2 (Waste / Landfills) 2019-2023...")
    subsector_rows = _http_get_json("https://data.epa.gov/efservice/PUB_DIM_SUBSECTOR/JSON")
    subsectors = {
        int(s["subsector_id"]): {
            "subsector_code": s["subsector_name"],
            "subsector_desc": s["subsector_desc"],
        }
        for s in subsector_rows
        if int(s["sector_id"]) == 2
    }
    gas_rows = _http_get_json("https://data.epa.gov/efservice/PUB_DIM_GHG/JSON")
    gases = {int(g["gas_id"]): g["gas_code"] for g in gas_rows}

    yearly_by_subsector: List[Dict[str, Any]] = []
    lf_2023_by_fac: Dict[int, Dict[str, float]] = defaultdict(
        lambda: {"ch4": 0.0, "co2": 0.0, "n2o": 0.0, "bioco2": 0.0}
    )

    for yr in [2019, 2020, 2021, 2022, 2023]:
        rows = _fetch_epa_paginated(
            f"https://data.epa.gov/efservice/PUB_FACTS_SECTOR_GHG_EMISSION/SECTOR_ID/2/YEAR/{yr}"
        )
        agg: Dict[int, Dict[str, Any]] = defaultdict(
            lambda: {"ch4": 0.0, "co2": 0.0, "n2o": 0.0, "bioco2": 0.0, "other_non_bio": 0.0, "facs": set()}
        )
        for r in rows:
            sid = int(r["subsector_id"])
            fid = int(r["facility_id"])
            raw_gid = r.get("gas_id")
            gcode = gases.get(int(raw_gid), "OTHER") if raw_gid is not None else "OTHER"
            val = float(r.get("co2e_emission") or 0.0)
            bucket = agg[sid]
            bucket["facs"].add(fid)
            if gcode == "CH4":
                bucket["ch4"] += val
            elif gcode == "CO2":
                bucket["co2"] += val
            elif gcode == "N2O":
                bucket["n2o"] += val
            elif gcode == "BIOCO2":
                bucket["bioco2"] += val
            else:
                bucket["other_non_bio"] += val

            if yr == 2023 and sid == 22:
                f_rec = lf_2023_by_fac[fid]
                if gcode == "CH4":
                    f_rec["ch4"] += val
                elif gcode == "CO2":
                    f_rec["co2"] += val
                elif gcode == "N2O":
                    f_rec["n2o"] += val
                elif gcode == "BIOCO2":
                    f_rec["bioco2"] += val

        for sid, b in sorted(agg.items()):
            meta = subsectors.get(sid, {"subsector_code": str(sid), "subsector_desc": str(sid)})
            non_bio = b["ch4"] + b["co2"] + b["n2o"] + b["other_non_bio"]
            yearly_by_subsector.append(
                {
                    "year": yr,
                    "subsector_id": sid,
                    "subsector_code": meta["subsector_code"],
                    "subsector_desc": meta["subsector_desc"],
                    "facility_count": len(b["facs"]),
                    "methane_ch4_co2e_mt": round(b["ch4"], 1),
                    "fossil_co2_mt": round(b["co2"], 1),
                    "n2o_co2e_mt": round(b["n2o"], 1),
                    "non_biogenic_total_mt": round(non_bio, 1),
                    "biogenic_co2_mt": round(b["bioco2"], 1),
                }
            )
        time.sleep(0.1)

    ranked_fids = sorted(
        lf_2023_by_fac.items(),
        key=lambda kv: kv[1]["ch4"] + kv[1]["co2"] + kv[1]["n2o"],
        reverse=True,
    )[:20]

    top_municipal_landfills_2023: List[Dict[str, Any]] = []
    for fid, vals in ranked_fids:
        dim = _http_get_json(f"https://data.epa.gov/efservice/PUB_DIM_FACILITY/FACILITY_ID/{fid}/YEAR/2023/JSON")
        info = dim[0] if isinstance(dim, list) and dim else {}
        non_bio = vals["ch4"] + vals["co2"] + vals["n2o"]
        top_municipal_landfills_2023.append(
            {
                "facility_id": fid,
                "facility_name": str(info.get("facility_name") or "").strip(),
                "parent_company": str(info.get("parent_company") or "").strip(),
                "city": str(info.get("city") or "").strip(),
                "state": str(info.get("state") or "").strip(),
                "methane_ch4_co2e_mt": round(vals["ch4"], 1),
                "non_biogenic_total_mt": round(non_bio, 1),
                "biogenic_co2_mt": round(vals["bioco2"], 1),
            }
        )
        time.sleep(0.06)

    return {
        "acquisition_method": "live_api",
        "source_name": "US EPA GHGRP Sector 2 (Waste / Municipal & Industrial Landfills, 2019-2023)",
        "source_url": "https://data.epa.gov/efservice/PUB_FACTS_SECTOR_GHG_EMISSION/SECTOR_ID/2/",
        "years": [2019, 2020, 2021, 2022, 2023],
        "latest_year": 2023,
        "yearly_by_subsector": yearly_by_subsector,
        "top_municipal_landfills_2023": top_municipal_landfills_2023,
    }


def fetch_sec_waste_operators() -> Dict[str, Any]:
    """Fetch FY2019-FY2025 SEC EDGAR 10-K / 20-F financials for public waste operators."""
    companies: List[Dict[str, Any]] = []
    for meta in SEC_WASTE_OPERATORS:
        print(f"Fetching SEC XBRL 10-K facts for waste operator {meta['ticker']} ({meta['cik']})")
        rec = _fetch_sec_company(meta, cohort="waste_operator")
        if not rec:
            raise RuntimeError(f"Failed to extract SEC CompanyFacts for {meta['ticker']}")
        companies.append(rec)
    return {
        "acquisition_method": "live_api",
        "source_name": "SEC EDGAR XBRL CompanyFacts API (US Public Waste & MRF Operators)",
        "source_url": "https://data.sec.gov/api/xbrl/companyfacts/",
        "company_count": len(companies),
        "companies": companies,
    }


def build_published_benchmarks() -> Dict[str, Any]:
    """Compile strictly source-cited published MRF, tipping fee, and NREL plastic benchmarks."""
    nerc_quarters_raw: List[Tuple[str, float, float, str]] = [
        ("2020-Q1", 45.34, 37.93, "NERC Q1 2020 Blended MRF Commodity Value Report"),
        ("2020-Q2", 59.58, 51.23, "NERC Q2 2020 Blended MRF Commodity Value Report"),
        ("2021-Q1", 99.73, 88.46, "NERC Q1 2021 Blended MRF Commodity Value Report"),
        ("2021-Q2", 134.26, 125.13, "NERC Q2 2021 Blended MRF Commodity Value Report"),
        ("2021-Q3", 184.63, 175.95, "NERC Q3 2021 Blended MRF Commodity Value Report"),
        ("2022-Q1", 147.12, 138.62, "NERC Q1 2022 Blended MRF Commodity Value Report"),
        ("2022-Q3", 109.94, 100.07, "NERC Q3 2022 Blended MRF Commodity Value Report"),
        ("2024-Q1", 111.72, 103.15, "NERC Q1 2024 Blended MRF Commodity Value Report"),
        ("2025-Q1", 102.34, 89.62, "NERC Q1 2025 Blended MRF Commodity Value Report"),
        ("2025-Q2", 96.21, 82.68, "NERC Q2 2025 Blended MRF Commodity Value Report"),
        ("2025-Q3", 75.14, 60.16, "NERC Q3 2025 Blended MRF Commodity Value Report"),
        ("2025-Q4", 68.41, 52.49, "NERC Q4 2025 Blended MRF Commodity Value Report"),
    ]

    nerc_series = [
        {
            "quarter": q,
            "without_residuals_usd_per_ton": wo,
            "with_residuals_usd_per_ton": wi,
            "residual_drag_usd_per_ton": round(wo - wi, 2),
            "source_citation": cite,
        }
        for q, wo, wi, cite in nerc_quarters_raw
    ]

    nrel_polymers = [
        {"polymer": "LDPE / LLDPE", "landfilled_kt": 13290, "market_value_usd_per_ton_range": [29, 131]},
        {"polymer": "PP", "landfilled_kt": 7202, "market_value_usd_per_ton_range": [244, 244]},
        {"polymer": "HDPE", "landfilled_kt": 6448, "market_value_usd_per_ton_range": [126, 705]},
        {"polymer": "PET", "landfilled_kt": 4554, "market_value_usd_per_ton_range": [294, 294]},
        {"polymer": "PS / EPS", "landfilled_kt": 2815, "market_value_usd_per_ton_range": [44, 44]},
        {"polymer": "Other Resins", "landfilled_kt": 2796, "market_value_usd_per_ton_range": None},
        {"polymer": "PVC", "landfilled_kt": 614, "market_value_usd_per_ton_range": None},
    ]

    return {
        "acquisition_method": "published_benchmark",
        "nerc_mrf_blended_value": {
            "source_name": "Northeast Recycling Council (NERC) Blended MRF Commodity Values Reports",
            "source_url": "https://nerc.org/news-and-updates/press-releases",
            "unit": "USD per ton of recyclables",
            "methodology_note": (
                "Published quarterly figures covering 11-12 Northeastern states. "
                "Missing quarters omitted, not interpolated."
            ),
            "processing_cost_benchmarks": [
                {"period": "2023-Q4", "avg_processing_cost_usd_per_ton": 93.09, "source": "NERC Q4 2023 Report"},
                {"period": "2024-Q2", "avg_processing_cost_usd_per_ton": 89.73, "source": "NERC Q2 2024 Report"},
            ],
            "quarters": nerc_series,
        },
        "eref_landfill_tipping_fees": {
            "source_name": "Environmental Research & Education Foundation (EREF) Analysis of MSW Landfill Tipping Fees",
            "source_url": "https://erefdn.org/analyzing-msw-landfill-tipping-fees/",
            "unit": "USD per US short ton (unweighted facility average gate rate)",
            "unit_weight": "US short ton (2,000 lb)",
            "national_annual": [
                {"year": 2018, "avg_tip_fee_usd_per_ton": 52.62},
                {"year": 2019, "avg_tip_fee_usd_per_ton": 55.36},
                {"year": 2020, "avg_tip_fee_usd_per_ton": 53.72},
                {"year": 2021, "avg_tip_fee_usd_per_ton": 54.03},
                {"year": 2022, "avg_tip_fee_usd_per_ton": 58.47},
                {"year": 2023, "avg_tip_fee_usd_per_ton": 56.80},
                {"year": 2024, "avg_tip_fee_usd_per_ton": 62.28},
            ],
            "regional_snapshot": [
                {"region": "Northeast", "year": 2023, "avg_tip_fee_usd_per_ton": 84.44},
                {"region": "Pacific", "year": 2024, "avg_tip_fee_usd_per_ton": 72.88},
                {"region": "Pacific", "year": 2023, "avg_tip_fee_usd_per_ton": 62.28},
                {"region": "Midwest", "year": 2023, "avg_tip_fee_usd_per_ton": 57.24},
                {"region": "South Central", "year": 2023, "avg_tip_fee_usd_per_ton": 45.25},
                {"region": "Southeast", "year": 2023, "avg_tip_fee_usd_per_ton": 43.18},
            ],
        },
        "nrel_landfilled_plastics_2022": {
            "source_name": "Milbrandt et al. (2022), National Renewable Energy Laboratory (NREL), Resources Conservation & Recycling",
            "source_url": "https://www.sciencedirect.com/science/article/pii/S0921344922001495",
            "scope": "U.S. post-consumer plastic waste across municipal landfills (2019 baseline published 2022)",
            "unit": "thousand_metric_tonnes",
            "baseline_year": 2019,
            "market_value_dollar_year": 2019,
            "us_total_plastic_waste_kt": 44000,
            "landfilled_share_pct": 86.0,
            "combusted_share_pct": 9.0,
            "recycled_share_pct": 5.0,
            "total_landfilled_kt": sum(p["landfilled_kt"] for p in nrel_polymers),
            "estimated_lost_market_value_usd_billions": 7.2,
            "embodied_energy_ej_per_year": 3.4,
            "by_polymer": nrel_polymers,
        },
        "trp_residential_capture_2024": {
            "source_name": "The Recycling Partnership - 2024 State of Recycling Report",
            "source_url": "https://recyclingpartnership.org/residential-recycling-report/",
            "recycled_pct": 21.0,
            "lost_at_household_pct": 76.0,
            "lost_at_mrf_pct": 3.0,
            "mrf_inbound_capture_efficiency_pct": 87.0,
            "typical_mrf_processing_cost_usd_per_ton_range": [80.0, 120.0],
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-warm", action="store_true", help="Re-download official EPA WARM v16 workbook")
    parser.add_argument("--skip-ghgrp", action="store_true", help="Reuse cached epa_ghgrp_waste from downstream_economics.json")
    args = parser.parse_args()

    epa_fate = fetch_epa_packaging_fate()
    warm_v16 = fetch_warm_v16(refresh=args.refresh_warm)

    downstream_path = OUT_DIR / "downstream_economics.json"
    if args.skip_ghgrp and downstream_path.exists():
        cached = json.loads(downstream_path.read_text(encoding="utf-8"))
        ghgrp_waste = cached["epa_ghgrp_waste"]
    else:
        ghgrp_waste = fetch_epa_ghgrp_waste()

    sec_waste = fetch_sec_waste_operators()
    benchmarks = build_published_benchmarks()

    downstream_payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "epa_warm_v16": warm_v16,
        "epa_ghgrp_waste": ghgrp_waste,
        "sec_waste_operators": sec_waste,
        "published_benchmarks": benchmarks,
    }

    _write_json(OUT_DIR / "epa_packaging_fate.json", epa_fate, compact=False)
    _write_json(downstream_path, downstream_payload, compact=False)

    print("\n=== Downstream Ingestion Summary ===")
    print(f"EPA Packaging tables: {len(epa_fate['materials'])} ({epa_fate['years'][0]}-{epa_fate['years'][-1]})")
    print(f"WARM v16 materials:   {len(warm_v16['materials'])}")
    print(f"EPA GHGRP Waste rows: {len(ghgrp_waste['yearly_by_subsector'])}, top landfills: {len(ghgrp_waste['top_municipal_landfills_2023'])}")
    print(f"SEC Waste operators:  {sec_waste['company_count']}")
    print(f"NERC quarters:        {len(benchmarks['nerc_mrf_blended_value']['quarters'])}")


if __name__ == "__main__":
    main()
