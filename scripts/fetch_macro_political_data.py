"""Fetch macro context, political-economy benchmarks, compute composite metrics, and unify DuckDB.

Live public feeds ingested:
1. World Bank Open Data API (USA/WLD Real GDP, Household Consumption, Population, US Mfg % GDP)
2. Our World in Data CO2 CSV (territorial CO2, trade-adjusted consumption CO2, primary energy)
3. US Bureau of Labor Statistics Public API v1 (2006-2025 monthly PPIs + CPI-U + CPI Food at Home)
4. US Census Bureau 2024 Population Estimates CSV (NST-EST2024-ALLDATA.csv)

Outputs:
- web/public/data/real/macro_context.json
- web/public/data/real/political_economy.json
- web/public/data/real/composite_metrics.json
- web/public/data/real/sources_catalog.json (refreshed with all 13 tables & 11 feeds)
- data/ecometrics_real.duckdb (13-table unified SQL research warehouse)
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import io
import json
import math
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Dict, List, Optional
import urllib.request

import duckdb
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_DIR = Path(__file__).resolve().parent
SRC_DIR = REPO_ROOT / "src"
for p in (SCRIPT_DIR, SRC_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from fetch_real_data import DB_PATH, OUT_DIR, _http_get_bytes, _http_get_json, _write_json  # noqa: E402
from packagingco_insights.analysis.political_economy import build_all_composite_metrics  # noqa: E402

WB_BASE = "https://api.worldbank.org/v2/country/{countries}/indicator/{ind}?format=json&per_page=500&date=1960:2025"
OWID_CO2_URL = "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"
BLS_API_URL = "https://api.bls.gov/publicAPI/v1/timeseries/data/"
CENSUS_POP_URL = "https://www2.census.gov/programs-surveys/popest/datasets/2020-2024/state/totals/NST-EST2024-ALLDATA.csv"

BLS_SERIES_META: Dict[str, Dict[str, str]] = {
    "WPU066": {"name": "PPI: Plastic Resins and Materials", "unit": "Index 1982=100"},
    "WPU0912": {"name": "PPI: Wastepaper (Recovered Fiber / OCC)", "unit": "Index 1982=100"},
    "WPU091503": {"name": "PPI: Paperboard Containers & Corrugated Boxes", "unit": "Index 1982=100"},
    "WPU0561": {"name": "PPI: Domestic Crude Petroleum", "unit": "Index 1982=100"},
    "CUUR0000SA0": {"name": "CPI-U: All Items (US City Average, NSA)", "unit": "Index 1982-84=100"},
    "CUUR0000SAF11": {"name": "CPI-U: Food at Home (Grocery CPG Deflator, NSA)", "unit": "Index 1982-84=100"},
    "CUUR0000SEFV": {"name": "CPI-U: Food Away From Home (Foodservice Deflator, NSA)", "unit": "Index 1982-84=100"},
    "CUUR0000SACL1E": {"name": "CPI-U: Commodities Less Food and Energy (Core Goods, NSA)", "unit": "Index 1982-84=100"},
    "CUUR0000SEGB": {"name": "CPI-U: Personal Care Products (Personal Care Deflator, NSA)", "unit": "Index 1982-84=100"},
}


def _fetch_world_bank() -> Dict[str, Any]:
    indicators = {
        "real_gdp_2015_usd": ("USA;WLD", "NY.GDP.MKTP.KD"),
        "real_household_cons_2015_usd": ("USA", "NE.CON.PRVT.KD"),
        "population": ("USA;WLD", "SP.POP.TOTL"),
        "us_mfg_pct_gdp": ("USA", "NV.IND.MANF.ZS"),
        "us_gdp_deflator_2020_base": ("USA", "NY.GDP.DEFL.ZS"),
    }
    out: Dict[str, Any] = {}
    for key, (countries, ind) in indicators.items():
        url = WB_BASE.format(countries=countries, ind=ind)
        print(f"Fetching World Bank {ind} ({countries})...")
        payload = _http_get_json(url)
        by_country: Dict[str, Dict[str, float]] = {}
        for row in payload[1]:
            if row.get("value") is not None:
                c = str(row["countryiso3code"])
                by_country.setdefault(c, {})[str(row["date"])] = round(float(row["value"]), 3)
        out[key] = {c: dict(sorted(v.items())) for c, v in by_country.items()}
        time.sleep(0.15)
    return out


def _fetch_owid_co2(wb_gdp: Dict[str, Dict[str, float]]) -> Dict[str, List[Dict[str, Any]]]:
    print(f"Fetching OWID CO2 CSV -> {OWID_CO2_URL}")
    raw = _http_get_bytes(OWID_CO2_URL).decode("utf-8")
    out: Dict[str, List[Dict[str, Any]]] = {"USA": [], "World": []}
    gdp_map = {"United States": wb_gdp["USA"], "World": wb_gdp["WLD"]}

    for row in csv.DictReader(io.StringIO(raw)):
        country = row.get("country")
        if country not in ("United States", "World"):
            continue
        yr = int(row["year"])
        if yr < 1960 or not row.get("co2"):
            continue
        co2_mt = float(row["co2"])
        cons_co2 = float(row["consumption_co2"]) if row.get("consumption_co2") else None
        trade_pct = float(row["trade_co2_share"]) if row.get("trade_co2_share") else None
        energy_twh = float(row["primary_energy_consumption"]) if row.get("primary_energy_consumption") else None
        g = gdp_map[country].get(str(yr))
        out_key = "USA" if country == "United States" else "World"
        out[out_key].append(
            {
                "year": yr,
                "co2_mt": round(co2_mt, 2),
                "consumption_co2_mt": round(cons_co2, 2) if cons_co2 is not None else None,
                "trade_co2_share_pct": round(trade_pct, 2) if trade_pct is not None else None,
                "primary_energy_consumption_twh": round(energy_twh, 1) if energy_twh is not None else None,
                "co2_kg_per_2015_usd_gdp": round((co2_mt * 1e9) / g, 4) if g else None,
                "consumption_co2_kg_per_2015_usd_gdp": round((cons_co2 * 1e9) / g, 4) if (cons_co2 and g) else None,
            }
        )
    return out


def _post_bls_window(series_ids: List[str], start_year: int, end_year: int) -> Dict[str, List[Dict[str, Any]]]:
    body = json.dumps(
        {
            "seriesid": series_ids,
            "startyear": str(start_year),
            "endyear": str(end_year),
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        BLS_API_URL,
        data=body,
        headers={"Content-Type": "application/json", "User-Agent": "EcoMetrics/2.0"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    if payload.get("status") != "REQUEST_SUCCEEDED":
        raise RuntimeError(f"BLS API error for {start_year}-{end_year}: {payload.get('message')}")
    out: Dict[str, List[Dict[str, Any]]] = {}
    for s in payload.get("Results", {}).get("series", []):
        out[s["seriesID"]] = s.get("data", [])
    return out


def _fetch_bls_series() -> Dict[str, Any]:
    series_ids = list(BLS_SERIES_META.keys())
    print("Fetching BLS Public API v1 PPI/CPI (2006-2015 & 2016-2025)...")
    w1 = _post_bls_window(series_ids, 2006, 2015)
    time.sleep(0.3)
    w2 = _post_bls_window(series_ids, 2016, 2025)

    out: Dict[str, Any] = {}
    for sid in series_ids:
        raw_obs = w1.get(sid, []) + w2.get(sid, [])
        monthly: List[Dict[str, Any]] = []
        by_q: Dict[str, List[float]] = {}
        by_y: Dict[str, List[float]] = {}
        for item in raw_obs:
            period = str(item.get("period") or "")
            if not period.startswith("M") or period == "M13":
                continue
            yr = int(item["year"])
            mo = int(period[1:])
            raw_val = str(item.get("value") or "").strip()
            if not raw_val or raw_val in {"-", "NA"}:
                continue
            val = float(raw_val)
            ym = f"{yr:04d}-{mo:02d}"
            qkey = f"{yr:04d}-Q{(mo - 1) // 3 + 1}"
            monthly.append({"month": ym, "year": yr, "mo": mo, "value": round(val, 3)})
            by_q.setdefault(qkey, []).append(val)
            by_y.setdefault(str(yr), []).append(val)

        monthly.sort(key=lambda r: r["month"])
        out[sid] = {
            **BLS_SERIES_META[sid],
            "observation_count": len(monthly),
            "monthly": monthly,
            "quarterly": {k: round(statistics.mean(v), 3) for k, v in sorted(by_q.items())},
            "annual": {k: round(statistics.mean(v), 3) for k, v in sorted(by_y.items())},
        }
    return out


def _fetch_census_state_pop() -> Dict[str, int]:
    print(f"Fetching US Census 2024 state population -> {CENSUS_POP_URL}")
    raw = _http_get_bytes(CENSUS_POP_URL).decode("utf-8-sig")
    pops: Dict[str, int] = {}
    for row in csv.DictReader(io.StringIO(raw)):
        name = str(row.get("NAME") or "").strip()
        val = row.get("POPESTIMATE2024")
        if name and val:
            pops[name] = int(val)
    return pops


def build_macro_context() -> Dict[str, Any]:
    wb = _fetch_world_bank()
    owid = _fetch_owid_co2(wb["real_gdp_2015_usd"])
    bls = _fetch_bls_series()
    census = _fetch_census_state_pop()
    return {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources": {
            "world_bank": "https://api.worldbank.org/v2/",
            "owid_co2": OWID_CO2_URL,
            "bls_public_api": BLS_API_URL,
            "us_census_2024": CENSUS_POP_URL,
        },
        "world_bank": wb,
        "owid_co2": owid,
        "bls_series": bls,
        "census_2024_population": census,
    }


def build_political_economy(
    census_pops: Dict[str, int],
    caa_schedules: Optional[Dict[str, Any]] = None,
    cpi_u_annual: Optional[Mapping[str, float]] = None,
    gdp_deflator_annual: Optional[Mapping[str, float]] = None,
) -> Dict[str, Any]:
    us_pop = float(census_pops["United States"])

    drs_raw = [
        ("CT", "Connecticut", 10, 44.0, 65.0, 92.0, "Doubled $0.05->$0.10 Jan 2024; CRI notes 2025 surge includes cross-border 5c NY arbitrage"),
        ("OR", "Oregon", 10, None, 87.0, 88.0, "10c since 2017; OBRC BottleDrop network + packaging EPR"),
        ("ME", "Maine", 5, None, 74.0, 69.0, "5c base (15c wine/spirits) + first US packaging EPR law"),
        ("MI", "Michigan", 10, None, 70.0, 69.0, "10c since 1978"),
        ("VT", "Vermont", 5, None, 70.0, 68.0, "5c base (15c liquor)"),
        ("NY", "New York", 5, None, 68.0, 68.0, "5c statutory deposit"),
        ("CA", "California", 5, None, 60.0, 59.0, "5c (<24 oz) / 10c (>=24 oz) + SB 54 packaging EPR"),
        ("HI", "Hawaii", 5, None, 54.0, 52.0, "5c certified redemption centers"),
        ("IA", "Iowa", 5, None, None, None, "5c deposit; CRI broader mixed-curbside estimate 49% (direct DRS tracking varies)"),
        ("MA", "Massachusetts", 5, None, 35.0, 33.0, "Lowest 2025 rate among 10 bottle-bill states"),
    ]
    drs_states: List[Dict[str, Any]] = []
    for abbr, name, cents, r23, r24, r25, note in drs_raw:
        pop = census_pops[name]
        row: Dict[str, Any] = {
            "state_abbr": abbr,
            "state_name": name,
            "deposit_cents": cents,
            "population_2024": pop,
            "rate_2023_pct": r23,
            "rate_2024_pct": r24,
            "rate_2025_pct": r25,
            "notes": note,
        }
        if abbr == "IA":
            row["broader_recovery_estimate_pct"] = 49.0
        drs_states.append(row)

    drs_pop = sum(s["population_2024"] for s in drs_states)

    epr_raw = [
        ("ME", "Maine", 2021, "LD 1541", "Northeast", [73.0, 111.0], "State-contracted PRO"),
        ("OR", "Oregon", 2021, "SB 582", "Pacific", [53.0, 66.0], "Circular Action Alliance"),
        ("CO", "Colorado", 2022, "HB 22-1355", "Mountains/Plains", [45.0, 53.0], "Circular Action Alliance"),
        ("CA", "California", 2022, "SB 54", "Pacific", [71.0, 84.0], "Circular Action Alliance"),
        ("MN", "Minnesota", 2024, "HF 3911", "Midwest", [68.0, 77.0], "Circular Action Alliance"),
        ("MD", "Maryland", 2025, "SB 901", "Northeast", [64.0, 84.0], "Circular Action Alliance"),
        ("WA", "Washington", 2025, "SB 5284", "Pacific", [77.0, 84.0], "Circular Action Alliance"),
    ]
    epr_meta_by_abbr = {
        s["state_abbr"]: s
        for s in (caa_schedules or {}).get("enacted_states", [])
    }
    drs_names = {s["state_name"] for s in drs_states}
    epr_states: List[Dict[str, Any]] = []
    for abbr, name, yr, bill, reg, tip_rng, pro in epr_raw:
        meta = epr_meta_by_abbr.get(abbr, {})
        epr_states.append(
            {
                "state_abbr": abbr,
                "state_name": name,
                "enacted_year": yr,
                "statute": bill,
                "region": reg,
                "eref_tip_fee_usd_per_ton_range": tip_rng,
                "pro": pro,
                "has_bottle_bill": name in drs_names,
                "population_2024": census_pops[name],
                "fee_schedule_status": meta.get("schedule_status", "not_published"),
                "published_schedule_label": meta.get("schedule_label", "Not Yet Published"),
                "category_count": int(meta.get("category_count", 0)),
                "schedule_pdf_url": meta.get("pdf_url"),
            }
        )

    epr_pop = sum(s["population_2024"] for s in epr_states)
    epr_names = {s["state_name"] for s in epr_states}
    union_pop = sum(census_pops[s] for s in (drs_names | epr_names))

    non_epr_benchmarks = [
        {
            "state_abbr": "TX",
            "state_name": "Texas",
            "region": "South Central",
            "eref_tip_fee_usd_per_ton_range": [38.0, 43.0],
            "population_2024": census_pops["Texas"],
            "note": "EREF South Central non-EPR benchmark",
        },
        {
            "state_abbr": "FL",
            "state_name": "Florida",
            "region": "Southeast",
            "eref_tip_fee_usd_per_ton_range": [52.0, 53.0],
            "population_2024": census_pops["Florida"],
            "note": "EREF Southeast non-EPR benchmark",
        },
        {
            "state_abbr": "PA",
            "state_name": "Pennsylvania",
            "region": "Northeast",
            "eref_tip_fee_usd_per_ton_range": [83.98, 85.45],
            "population_2024": census_pops["Pennsylvania"],
            "note": "EREF 2023-2024 Northeast non-EPR state benchmark; high tipping fees without EPR",
        },
        {
            "state_abbr": "OH",
            "state_name": "Ohio",
            "region": "Midwest",
            "eref_tip_fee_usd_per_ton_range": [52.28, 62.0],
            "population_2024": census_pops["Ohio"],
            "note": "EREF 2023-2024 Midwest non-EPR state benchmark",
        },
    ]

    cpi20 = float((cpi_u_annual or {}).get("2020", 258.811))
    cpi25 = float((cpi_u_annual or {}).get("2025", 321.943))
    cpi_u_factor = cpi25 / cpi20

    defl20 = float((gdp_deflator_annual or {}).get("2020", 100.0))
    defl25 = float((gdp_deflator_annual or {}).get("2025", 122.3616))
    gdp_defl_factor = defl25 / defl20

    cpi_u_1978 = 65.2  # BLS CUUR0000SA0 1978 annual average
    mi_real_1978_usd = 0.10 * (cpi_u_1978 / cpi25)
    mi_equiv_2025_usd = 0.10 * (cpi25 / cpi_u_1978)

    return {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "us_population_2024": int(us_pop),
        "epa_sc_ghg_2023": {
            "acquisition_method": "published_official_table",
            "source_name": "US EPA Report on the Social Cost of Greenhouse Gases (Nov 2023), 1.5%/2.0%/2.5% Discount Rates (2020 USD & BEA/WDI GDP Deflator 2025 USD)",
            "source_url": "https://www.epa.gov/environmental-economics/scghg",
            "discount_rate_pct": 2.0,
            "dollar_year": 2020,
            "inflated_dollar_year": 2025,
            "deflator_method": "World Bank / BEA US GDP Implicit Price Deflator (NY.GDP.DEFL.ZS)",
            "gdp_deflator_2020_to_2025_factor": round(gdp_defl_factor, 6),
            "cpi_u_2020_to_2025_factor": round(cpi_u_factor, 6),
            "ghgrp_ch4_gwp100": 25.0,
            "methodology_note": (
                "EPA GHGRP reports CH4 in AR4 CO2e (GWP-100 = 25). At EPA's low 2.0% discount rate, CO2 multi-century "
                "persistence places SC-CH4/SC-CO2 (~9.52x) well below GWP-100 (25x); higher discount rates increase "
                "near-term methane's relative weight. Primary 2025-USD values follow EPA's standard GDP implicit price "
                "deflator practice (NY.GDP.DEFL.ZS, 1.2236x); BLS CPI-U (1.2439x) is retained as sensitivity."
            ),
            "sc_co2_usd_per_mt": {"2020": 190, "2025": 210, "2030": 230},
            "sc_ch4_usd_per_mt": {"2020": 1600, "2025": 2000, "2030": 2400},
            "sc_co2_2025_usd_per_mt_by_discount_rate": {
                "1.5%": {"usd_2020": 360, "usd_2025": round(360 * gdp_defl_factor, 1), "usd_2025_cpiu": round(360 * cpi_u_factor, 1)},
                "2.0%": {"usd_2020": 210, "usd_2025": round(210 * gdp_defl_factor, 1), "usd_2025_cpiu": round(210 * cpi_u_factor, 1)},
                "2.5%": {"usd_2020": 130, "usd_2025": round(130 * gdp_defl_factor, 1), "usd_2025_cpiu": round(130 * cpi_u_factor, 1)},
            },
            "sc_ch4_2025_usd_per_mt_by_discount_rate": {
                "1.5%": {"usd_2020": 2700, "usd_2025": round(2700 * gdp_defl_factor, 1), "usd_2025_cpiu": round(2700 * cpi_u_factor, 1)},
                "2.0%": {"usd_2020": 2000, "usd_2025": round(2000 * gdp_defl_factor, 1), "usd_2025_cpiu": round(2000 * cpi_u_factor, 1)},
                "2.5%": {"usd_2020": 1600, "usd_2025": round(1600 * gdp_defl_factor, 1), "usd_2025_cpiu": round(1600 * cpi_u_factor, 1)},
            },
        },
        "us_deposit_systems": {
            "acquisition_method": "published_benchmark",
            "source_name": "Container Recycling Institute (CRI) Bottle Bill Redemption Data (2023-2025) x US Census 2024",
            "source_url": "https://www.container-recycling.org/",
            "national_comparison": {
                "on_deposit_avg_recycling_pct": 64.0,
                "non_deposit_avg_recycling_pct": 26.0,
                "deposit_capture_multiple": 2.46,
            },
            "mi_real_deposit_erosion": {
                "enacted_year": 1978,
                "nominal_deposit_usd": 0.10,
                "bls_cpiu_1978": cpi_u_1978,
                "bls_cpiu_2025": round(cpi25, 3),
                "real_value_in_1978_usd": round(mi_real_1978_usd, 4),
                "equivalent_2025_usd": round(mi_equiv_2025_usd, 2),
                "real_erosion_pct": round(((mi_real_1978_usd / 0.10) - 1.0) * 100.0, 1),
            },
            "total_population_millions": round(drs_pop / 1e6, 2),
            "us_population_share_pct": round((drs_pop / us_pop) * 100.0, 1),
            "states": drs_states,
        },
        "us_state_epr_laws": {
            "acquisition_method": "published_official_registry",
            "source_name": "Enacted US State Packaging EPR Statutes (as of May 2025) x US Census 2024 x EREF Tipping Fees",
            "source_url": "https://circularactionalliance.org/",
            "total_population_millions": round(epr_pop / 1e6, 2),
            "us_population_share_pct": round((epr_pop / us_pop) * 100.0, 1),
            "combined_any_policy_population_millions": round(union_pop / 1e6, 2),
            "combined_any_policy_us_pop_share_pct": round((union_pop / us_pop) * 100.0, 1),
            "states": epr_states,
            "non_epr_comparison_benchmarks": non_epr_benchmarks,
        },
        "sec_10k_mda_volume_pricing": {
            "source_name": "SEC EDGAR Form 10-K Item 7 MD&A Net Sales / Comparable Sales Disaggregation Tables (FY2020-FY2025)",
            "source_url": "https://www.sec.gov/edgar/searchedgar/companysearch",
            "companies": {
                "KO": {
                    "window": "2019-2025",
                    "years": [2020, 2021, 2022, 2023, 2024, 2025],
                    "vol": [-7.0, 9.0, 5.0, 2.0, 2.0, 1.0],
                    "price": [-2.0, 6.0, 11.0, 10.0, 11.0, 4.0],
                    "fx": [-2.0, 1.0, -7.0, -4.0, -5.0, -2.0],
                    "acq": [0.0, 0.0, 2.0, -1.0, -4.0, -1.0],
                    "unit_cases_2019_b": 30.3,
                    "unit_cases_2025_b": 33.8,
                    "disclosure_type": "Unit cases & conc. vol/price/FX",
                },
                "PEP": {
                    "window": "2019-2025",
                    "years": [2020, 2021, 2022, 2023, 2024, 2025],
                    "vol": [2.0, 4.0, 0.0, -3.0, -2.0, -2.0],
                    "price": [2.0, 5.0, 14.0, 13.0, 4.0, 4.0],
                    "fx": [-2.0, 1.0, -3.0, -2.0, -1.5, 0.0],
                    "acq": [3.0, 2.0, -4.0, 0.0, 0.0, 1.0],
                    "disclosure_type": "Organic vol & effective net pricing",
                },
                "CL": {
                    "window": "2019-2025",
                    "years": [2020, 2021, 2022, 2023, 2024, 2025],
                    "vol": [5.5, 1.0, -2.0, -0.5, 3.1, -0.4],
                    "price": [3.0, 3.5, 9.5, 10.0, 4.4, 2.1],
                    "fx": [-3.5, 1.5, -4.5, -1.0, -4.1, -0.3],
                    "acq": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
                    "disclosure_type": "Worldwide vol (incl. M&A) & net selling price",
                },
                "MDLZ": {
                    "window": "2019-2025",
                    "years": [2020, 2021, 2022, 2023, 2024, 2025],
                    "vol": [1.8, 2.6, 2.6, 1.3, -1.0, -3.7],
                    "price": [1.9, 2.6, 9.7, 13.4, 5.3, 8.0],
                    "fx": [-2.4, 1.7, -6.6, -3.5, -2.0, 0.7],
                    "acq": [1.5, 1.1, 4.0, 3.2, 0.3, 0.8],
                    "disclosure_type": "Organic vol/mix & net pricing",
                },
                "KDP": {
                    "window": "2020-2025",
                    "years": [2021, 2022, 2023, 2024, 2025],
                    "vol": [5.7, 0.5, -2.1, 2.7, 4.8],
                    "price": [2.7, 10.6, 7.0, 1.2, 3.8],
                    "fx": [0.8, -0.3, 0.5, -0.3, -0.4],
                    "acq": [0.0, 0.0, 0.0, 0.0, 0.0],
                    "disclosure_type": "Consolidated vol/mix (incl. M&A) & net price",
                },
                "MKC": {
                    "window": "2019-2025",
                    "years": [2020, 2021, 2022, 2023, 2024, 2025],
                    "vol": [3.7, 5.5, -4.5, -2.6, 0.3, 1.2],
                    "price": [1.6, 0.8, 7.7, 8.5, 0.5, 0.7],
                    "fx": [-0.6, 2.4, -2.5, -0.6, 0.3, -0.2],
                    "acq": [0.0, 4.1, -0.2, -0.4, -0.2, 0.0],
                    "disclosure_type": "Consolidated vol/mix & pricing actions",
                },
                "TGT": {
                    "window": "2020-2025",
                    "years": [2021, 2022, 2023, 2024, 2025],
                    "vol": [12.3, 2.1, -2.4, 1.4, -2.2],
                    "price": [0.4, 0.1, -1.4, -1.3, -0.4],
                    "fx": [0.0, 0.0, 0.0, 0.0, 0.0],
                    "acq": [0.0, 0.0, 0.0, 0.0, 0.0],
                    "disclosure_type": "Comp transactions (traffic) & avg ticket",
                },
            },
            "not_reported_notes": {
                "SBUX": "Global store footprint grew +31.1% from 31,256 (FY2019) to 40,990 stores (FY2025); Form 10-K reports same-store comp traffic/ticket only after FY2021 without a consolidated unit-volume bridge covering new openings.",
                "WMT": "FY2020-FY2022 Form 10-Ks report numeric U.S. comparable sales percentages and qualitative commentary on customer transactions/average ticket without a consolidated numeric traffic-vs-price split.",
            },
        },
    }


def rebuild_unified_warehouse(
    emf: Dict[str, Any],
    sec: Dict[str, Any],
    epa_fac: Dict[str, Any],
    epa_fate: Dict[str, Any],
    downstream: Dict[str, Any],
    macro: Dict[str, Any],
    policy: Dict[str, Any],
    caa_schedules: Dict[str, Any],
) -> Dict[str, Any]:
    """Rebuild data/ecometrics_real.duckdb (13 tables) and sources_catalog.json (11 sources)."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if DB_PATH.exists():
        DB_PATH.unlink()

    emf_rows = [
        {
            "company_name": c["company_name"],
            "category": c["category"],
            "sector": c["sector"],
            "hq": c["hq"],
            "ticker": c["ticker"],
            "latest_year": c["latest_year"],
            "latest_weight_mt": c["latest_weight_mt"],
            "latest_pcr_pct": c["latest_pcr_pct"],
            "latest_d4r_pct": c["latest_d4r_pct"],
            "portfolio_disclosed": c["portfolio_disclosed"],
            "gc2030_signatory": c["gc2030_signatory"],
        }
        for c in emf["companies"]
    ]
    emf_hist_rows = [
        {
            "company_name": c["company_name"],
            "year": h["year"],
            "weight_mt": h["weight_mt"],
            "pcr_pct": h["pcr_pct"],
            "d4r_pct": h["d4r_pct"],
            "recyclable_pct": h["recyclable_pct"],
        }
        for c in emf["companies"]
        for h in c["history"]
    ]
    sec_rows = [
        {
            "ticker": c["ticker"],
            "cik": c["cik"],
            "display_name": c["display_name"],
            "cohort": c["cohort"],
            "substrate": c["substrate"],
            "fiscal_year": a["fiscal_year"],
            "period_end": a["period_end"],
            "form": a["form"],
            "revenue_usd": a["revenue_usd"],
            "cogs_usd": a["cogs_usd"],
            "operating_income_usd": a["operating_income_usd"],
            "gross_margin_pct": a["gross_margin_pct"],
            "operating_margin_pct": a["operating_margin_pct"],
            "ebitda_margin_pct": a.get("ebitda_margin_pct"),
            "da_pct_rev": a.get("da_pct_rev"),
            "capex_pct_rev": a.get("capex_pct_rev"),
            "roic_pct": a.get("roic_pct"),
            "rotic_pct": a.get("rotic_pct"),
            "ebita_to_tangible_ic_pct": a.get("ebita_to_tangible_ic_pct"),
            "gw_intangibles_pct_assets": a.get("gw_intangibles_pct_assets"),
            "ebit_to_net_ppe_pct": a.get("ebit_to_net_ppe_pct"),
            "roa_ebit_pct": a.get("roa_ebit_pct"),
        }
        for c in sec["companies"]
        for a in c["annuals"]
    ]
    waste_sec_rows = [
        {
            "ticker": c["ticker"],
            "cik": c["cik"],
            "display_name": c["display_name"],
            "substrate": c["substrate"],
            "fiscal_year": a["fiscal_year"],
            "period_end": a["period_end"],
            "form": a["form"],
            "revenue_usd": a["revenue_usd"],
            "cogs_usd": a["cogs_usd"],
            "operating_income_usd": a["operating_income_usd"],
            "gross_margin_pct": a["gross_margin_pct"],
            "operating_margin_pct": a["operating_margin_pct"],
            "ebitda_margin_pct": a.get("ebitda_margin_pct"),
            "da_pct_rev": a.get("da_pct_rev"),
            "capex_pct_rev": a.get("capex_pct_rev"),
            "roic_pct": a.get("roic_pct"),
            "rotic_pct": a.get("rotic_pct"),
            "ebita_to_tangible_ic_pct": a.get("ebita_to_tangible_ic_pct"),
            "gw_intangibles_pct_assets": a.get("gw_intangibles_pct_assets"),
            "ebit_to_net_ppe_pct": a.get("ebit_to_net_ppe_pct"),
            "roa_ebit_pct": a.get("roa_ebit_pct"),
        }
        for c in downstream["sec_waste_operators"]["companies"]
        for a in c["annuals"]
    ]
    fate_rows = [
        {
            "material_key": m["key"],
            "label": m["label"],
            **r,
        }
        for m in epa_fate["materials"]
        for r in m["by_year"]
    ]
    warm_rows = [
        {
            "material": w["material"],
            "category": w["category"],
            "ghg_source_reduction": w["ghg_mtco2e_per_short_ton"]["source_reduction"],
            "ghg_recycling": w["ghg_mtco2e_per_short_ton"]["recycling"],
            "ghg_landfilling": w["ghg_mtco2e_per_short_ton"]["landfilling"],
            "ghg_combustion": w["ghg_mtco2e_per_short_ton"]["combustion"],
            "energy_source_reduction": w["energy_mmbtu_per_short_ton"].get("source_reduction"),
            "energy_recycling": w["energy_mmbtu_per_short_ton"].get("recycling"),
            "energy_landfilling": w["energy_mmbtu_per_short_ton"].get("landfilling"),
            "recycle_minus_landfill_mtco2e": w["recycle_minus_landfill_mtco2e"],
        }
        for w in downstream["epa_warm_v16"]["materials"]
    ]
    macro_rows: List[Dict[str, Any]] = []
    for c_key, wb_code in [("USA", "USA"), ("World", "WLD")]:
        gdp_c = macro["world_bank"]["real_gdp_2015_usd"][wb_code]
        pop_c = macro["world_bank"]["population"][wb_code]
        cons_c = macro["world_bank"]["real_household_cons_2015_usd"].get(wb_code, {})
        for row in macro["owid_co2"][c_key]:
            y_s = str(row["year"])
            macro_rows.append(
                {
                    "region": c_key,
                    "year": row["year"],
                    "real_gdp_2015_usd": gdp_c.get(y_s),
                    "real_household_cons_2015_usd": cons_c.get(y_s),
                    "population": pop_c.get(y_s),
                    "co2_mt": row["co2_mt"],
                    "consumption_co2_mt": row["consumption_co2_mt"],
                    "trade_co2_share_pct": row["trade_co2_share_pct"],
                    "co2_kg_per_2015_usd_gdp": row["co2_kg_per_2015_usd_gdp"],
                }
            )
    bls_rows = [
        {"series_id": sid, "series_name": meta["name"], **obs}
        for sid, meta in macro["bls_series"].items()
        for obs in meta["monthly"]
    ]

    drs_by_name = {s["state_name"]: s for s in policy["us_deposit_systems"]["states"]}
    epr_by_name = {s["state_name"]: s for s in policy["us_state_epr_laws"]["states"]}
    non_states = {"United States", "Puerto Rico", "Northeast Region", "Midwest Region", "South Region", "West Region"}
    state_rows = []
    for sname, pop in macro["census_2024_population"].items():
        if sname in non_states:
            continue
        d = drs_by_name.get(sname)
        e = epr_by_name.get(sname)
        state_rows.append(
            {
                "state_name": sname,
                "population_2024": pop,
                "has_bottle_bill": bool(d),
                "deposit_cents": d["deposit_cents"] if d else None,
                "redemption_2025_pct": d["rate_2025_pct"] if d else None,
                "has_packaging_epr": bool(e),
                "epr_enacted_year": e["enacted_year"] if e else None,
                "epr_statute": e["statute"] if e else None,
            }
        )

    caa_fee_rows: List[Dict[str, Any]] = []
    for sched in caa_schedules["schedules"].values():
        for row in sched["rows"]:
            caa_fee_rows.append(
                {
                    "state": row["state"],
                    "schedule_year": row["schedule_year"],
                    "schedule_status": row["schedule_status"],
                    "material_class": row["material_class"],
                    "reporting_code": row.get("reporting_code"),
                    "category": row["category"],
                    "list_type": row["list_type"],
                    "base_rate_usd_per_lb": row["base_rate_usd_per_lb"],
                    "surcharge_or_drawdown_usd_per_lb": row["surcharge_or_drawdown_usd_per_lb"],
                    "final_rate_usd_per_lb": row["final_rate_usd_per_lb"],
                    "component_fee_usd_per_unit": row.get("ppmf_component_fee_usd_per_unit", 0.0),
                }
            )

    table_frames = [
        ("emf_cpg_signatories", pd.DataFrame(emf_rows)),
        ("emf_cpg_history", pd.DataFrame(emf_hist_rows)),
        ("sec_company_financials", pd.DataFrame(sec_rows)),
        ("sec_waste_operators", pd.DataFrame(waste_sec_rows)),
        ("epa_ghgrp_facilities", pd.DataFrame(epa_fac["facilities"])),
        ("epa_ghgrp_yearly_sector", pd.DataFrame(epa_fac["yearly_by_sector"])),
        ("epa_packaging_fate", pd.DataFrame(fate_rows)),
        ("epa_warm_v16", pd.DataFrame(warm_rows)),
        ("epa_ghgrp_waste", pd.DataFrame(downstream["epa_ghgrp_waste"]["yearly_by_subsector"])),
        ("macro_us_world_annual", pd.DataFrame(macro_rows)),
        ("bls_commodity_cpi_monthly", pd.DataFrame(bls_rows)),
        ("us_state_policy_matrix", pd.DataFrame(state_rows)),
        ("caa_epr_fee_schedules", pd.DataFrame(caa_fee_rows)),
    ]

    conn = duckdb.connect(str(DB_PATH))
    catalog_tables: List[Dict[str, Any]] = []
    try:
        for tname, df in table_frames:
            vname = f"v_{tname}"
            conn.register(vname, df)
            conn.execute(f"CREATE TABLE {tname} AS SELECT * FROM {vname}")
            conn.unregister(vname)
            row_count = int(conn.execute(f"SELECT COUNT(*) FROM {tname}").fetchall()[0][0])
            desc_df = conn.execute(f"DESCRIBE {tname}").fetchdf()
            sample_df = conn.execute(f"SELECT * FROM {tname} LIMIT 5").fetchdf()
            cols = []
            for cr in desc_df.itertuples(index=False):
                cname = str(cr.column_name)
                null_cnt = int(conn.execute(f'SELECT COUNT(*) FROM {tname} WHERE "{cname}" IS NULL').fetchall()[0][0])
                cols.append(
                    {
                        "name": cname,
                        "type": str(cr.column_type),
                        "null_count": null_cnt,
                        "null_pct": round((null_cnt / row_count) * 100.0, 2) if row_count > 0 else 0.0,
                    }
                )
            samples = []
            for rec in sample_df.to_dict(orient="records"):
                clean = {}
                for k, v in rec.items():
                    if v is None or (isinstance(v, float) and math.isnan(v)):
                        clean[k] = None
                    elif hasattr(v, "item"):
                        clean[k] = v.item()
                    else:
                        clean[k] = v
                samples.append(clean)
            catalog_tables.append(
                {
                    "name": tname,
                    "row_count": row_count,
                    "column_count": len(cols),
                    "columns": cols,
                    "sample_rows": samples,
                }
            )
    finally:
        conn.close()

    return {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "database": "ecometrics_real.duckdb",
        "sources": [
            {
                "id": "emf_2026",
                "name": emf["source_name"],
                "scope": "Global brand owners, retailers, and packaging producers (>10k MT plastic or >$500M rev)",
                "period": "2018-2025",
                "record_count": emf["company_count"],
                "url": "https://gc-data.emf.org/files/2026-Progress-Report-Data-Sheet.xlsx",
                "portal_url": "https://gc-data.emf.org/",
            },
            {
                "id": "sec_edgar",
                "name": "SEC EDGAR XBRL CompanyFacts API (Converters, CPGs & Waste Operators)",
                "scope": "26 NYSE/Nasdaq packaging converters, CPG issuers & public waste operators (10-K / 20-F USD)",
                "period": "2019-2025",
                "record_count": len(sec_rows) + len(waste_sec_rows),
                "url": "https://data.sec.gov/api/xbrl/companyfacts/",
                "portal_url": "https://www.sec.gov/edgar/searchedgar/companysearch",
            },
            {
                "id": "epa_ghgrp",
                "name": "US EPA GHGRP Envirofacts API (Packaging Plants + Sector 2 Waste Landfills)",
                "scope": f"{epa_fac['facility_count']} active packaging-chain plants (71 zero-emission sites excluded) + 1,333 MSW landfills, industrial landfills & combustion sites",
                "period": "2019-2023",
                "record_count": epa_fac["facility_count"] + len(downstream["epa_ghgrp_waste"]["yearly_by_subsector"]),
                "url": "https://data.epa.gov/efservice/",
                "portal_url": "https://ghgdata.epa.gov/ghgp/main.do",
            },
            {
                "id": "epa_smm_1960_2018",
                "name": epa_fate["source_name"],
                "scope": "8 Containers & Packaging material tables (generation, recycling, combustion, landfilling)",
                "period": "1960-2018",
                "record_count": len(fate_rows),
                "url": epa_fate["source_url"],
                "portal_url": epa_fate["national_overview_url"],
            },
            {
                "id": "epa_warm_v16",
                "name": downstream["epa_warm_v16"]["source_name"],
                "scope": "Lifecycle GHG (MTCO2e/st) & Energy (MMBTU/st) factors across 12 packaging materials",
                "period": "WARM v16 (Dec 2023)",
                "record_count": len(warm_rows),
                "url": downstream["epa_warm_v16"]["source_url"],
                "portal_url": "https://www.epa.gov/warm/versions-waste-reduction-model-warm",
            },
            {
                "id": "world_bank_wdi",
                "name": "World Bank Open Data API (Real GDP, Household Consumption, Population, US Mfg %)",
                "scope": "Constant 2015 USD Real GDP & Household Consumption for USA and World",
                "period": "1960-2025",
                "record_count": len(macro_rows),
                "url": "https://api.worldbank.org/v2/",
                "portal_url": "https://data.worldbank.org/",
            },
            {
                "id": "owid_co2",
                "name": "Our World in Data CO2 & Greenhouse Gas Emissions Dataset",
                "scope": "US & World territorial CO2, trade-adjusted consumption CO2, and primary energy",
                "period": "1960-2023",
                "record_count": len(macro["owid_co2"]["USA"]) + len(macro["owid_co2"]["World"]),
                "url": OWID_CO2_URL,
                "portal_url": "https://ourworldindata.org/co2-emissions",
            },
            {
                "id": "bls_ppi_cpi",
                "name": "US Bureau of Labor Statistics Public API v1 (Commodity PPI & CPI)",
                "scope": "Monthly PPI (Plastic Resins, Wastepaper, Corrugated, Crude Oil) & CPI-U / Food at Home",
                "period": "2006-2025",
                "record_count": len(bls_rows),
                "url": BLS_API_URL,
                "portal_url": "https://www.bls.gov/data/",
            },
            {
                "id": "us_census_2024",
                "name": "US Census Bureau State Population Estimates (NST-EST2024-ALLDATA)",
                "scope": "2024 resident population for US states crossed with Bottle Bill & Packaging EPR laws",
                "period": "2024",
                "record_count": len(state_rows),
                "url": CENSUS_POP_URL,
                "portal_url": "https://www.census.gov/data/tables/time-series/demo/popest/2020s-state-total.html",
            },
            {
                "id": "benchmarks_and_policy",
                "name": "Published Recycling, SC-GHG & Bottle Bill Benchmarks (EPA SC-GHG, CRI, NERC, EREF, NREL, TRP)",
                "scope": "EPA 2023 SC-CO2/SC-CH4, 10 Bottle Bill states, 7 enacted EPR states, NERC/EREF/NREL/TRP",
                "period": "2018-2026",
                "record_count": len(downstream["published_benchmarks"]["nerc_mrf_blended_value"]["quarters"]) + 17,
                "url": "https://www.container-recycling.org/",
                "portal_url": "https://www.epa.gov/environmental-economics/scghg",
            },
            {
                "id": "caa_epr_2027_schedules",
                "name": "Circular Action Alliance (CAA) Official 2027 State EPR Fee Schedules (CA, CO, OR, WA)",
                "scope": "226 verbatim reporting categories across CA SB 54 Prelim, CO HB 22-1355 Final, OR SB 582 Final, WA SB 5284 Early",
                "period": "2027 (Published Oct-Nov 2026)",
                "record_count": len(caa_fee_rows),
                "url": "https://circularactionalliance.org/ca-2027-producer-fees/",
                "portal_url": "https://circularactionalliance.org/",
            },
        ],
        "table_count": len(catalog_tables),
        "tables": catalog_tables,
    }


def main() -> None:
    emf = json.loads((OUT_DIR / "emf_cpg.json").read_text(encoding="utf-8"))
    sec = json.loads((OUT_DIR / "sec_financials.json").read_text(encoding="utf-8"))
    epa_fac = json.loads((OUT_DIR / "epa_facilities.json").read_text(encoding="utf-8"))
    rates = json.loads((OUT_DIR / "resin_epr_rates.json").read_text(encoding="utf-8"))
    epa_fate = json.loads((OUT_DIR / "epa_packaging_fate.json").read_text(encoding="utf-8"))
    downstream = json.loads((OUT_DIR / "downstream_economics.json").read_text(encoding="utf-8"))
    caa_schedules = json.loads((OUT_DIR / "caa_epr_schedules.json").read_text(encoding="utf-8"))

    macro = build_macro_context()
    policy = build_political_economy(
        macro["census_2024_population"],
        caa_schedules,
        cpi_u_annual=macro["bls_series"]["CUUR0000SA0"]["annual"],
        gdp_deflator_annual=macro["world_bank"]["us_gdp_deflator_2020_base"]["USA"],
    )
    composite = build_all_composite_metrics(
        emf, sec, epa_fac, rates, epa_fate, downstream, macro, policy, caa_schedules=caa_schedules
    )
    catalog = rebuild_unified_warehouse(emf, sec, epa_fac, epa_fate, downstream, macro, policy, caa_schedules)

    _write_json(OUT_DIR / "macro_context.json", macro, compact=False)
    _write_json(OUT_DIR / "political_economy.json", policy, compact=False)
    _write_json(OUT_DIR / "composite_metrics.json", composite, compact=False)
    _write_json(OUT_DIR / "sources_catalog.json", catalog)

    print("\n=== Macro & Political-Economy Warehouse Summary ===")
    print(f"World Bank GDP years (USA): {len(macro['world_bank']['real_gdp_2015_usd']['USA'])}")
    print(f"BLS series loaded:          {len(macro['bls_series'])} (2006-2025 monthly)")
    print(f"Unified DuckDB tables:      {catalog['table_count']}")
    print(f"Sources catalog entries:    {len(catalog['sources'])}")


if __name__ == "__main__":
    main()
