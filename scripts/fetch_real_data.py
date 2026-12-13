"""Fetch, validate, and normalize real public datasets for EcoMetrics.

Sources:
1. Ellen MacArthur Foundation Global Commitment 2026 Data Sheet (.xlsx)
2. SEC EDGAR CompanyFacts XBRL JSON API (10-K / 20-F annual USD financials)
3. US EPA GHGRP Envirofacts REST API (2019-2023 US packaging-chain facilities)
4. Statutory US EPR Plastic Resin Schedules (OR CAA, CO CAA, CA SB 54, US Mix)

Outputs:
- web/public/data/real/emf_cpg.json
- web/public/data/real/sec_financials.json
- web/public/data/real/epa_facilities.json
- web/public/data/real/resin_epr_rates.json
- web/public/data/real/sources_catalog.json
- data/ecometrics_real.duckdb (local DuckDB warehouse)
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.request

import duckdb
import openpyxl
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "data" / "raw"
DB_PATH = REPO_ROOT / "data" / "ecometrics_real.duckdb"
OUT_DIR = REPO_ROOT / "web" / "public" / "data" / "real"

SEC_USER_AGENT = "EcoMetrics Research connerkup@gmail.com"
HTTP_USER_AGENT = "Mozilla/5.0 (compatible; EcoMetrics/2.0; +https://github.com/connerkup/ecometrics)"

EMF_2026_URL = "https://gc-data.emf.org/files/2026-Progress-Report-Data-Sheet.xlsx"

# Match EMF 2026 Company name (exact) -> SEC issuer metadata
EMF_TO_SEC: Dict[str, Dict[str, str]] = {
    "The Coca-Cola Company": {"ticker": "KO", "cik": "0000021344", "cohort": "cpg"},
    "PepsiCo": {"ticker": "PEP", "cik": "0000077476", "cohort": "cpg"},
    "Colgate-Palmolive Company": {"ticker": "CL", "cik": "0000021665", "cohort": "cpg"},
    "Keurig Dr Pepper": {"ticker": "KDP", "cik": "0001418135", "cohort": "cpg"},
    "Mondelez International": {"ticker": "MDLZ", "cik": "0001103982", "cohort": "cpg"},
    "Starbucks Coffee Company": {"ticker": "SBUX", "cik": "0000829224", "cohort": "cpg"},
    "Target Corporation": {"ticker": "TGT", "cik": "0000027419", "cohort": "cpg"},
    "Walmart Inc.": {"ticker": "WMT", "cik": "0000104169", "cohort": "cpg"},
    "McCormick & Company Inc.": {"ticker": "MKC", "cik": "0000063754", "cohort": "cpg"},
    "Coty": {"ticker": "COTY", "cik": "0001024305", "cohort": "cpg"},
    "Coca-Cola FEMSA": {"ticker": "KOF", "cik": "0000910631", "cohort": "cpg"},
    "Diageo": {"ticker": "DEO", "cik": "0000835403", "cohort": "cpg"},
    "Amcor": {"ticker": "AMCR", "cik": "0001748790", "cohort": "converter"},
    "AptarGroup Inc.": {"ticker": "ATR", "cik": "0000896622", "cohort": "converter"},
    "Silgan Plastics": {"ticker": "SLGN", "cik": "0000849869", "cohort": "converter"},
}

SEC_CONVERTERS: List[Dict[str, str]] = [
    {"ticker": "AMCR", "cik": "0001748790", "name": "Amcor plc", "substrate": "Plastics & Flexibles"},
    {"ticker": "BALL", "cik": "0000009389", "name": "Ball Corporation", "substrate": "Aluminum Cans"},
    {"ticker": "GPK", "cik": "0001408075", "name": "Graphic Packaging Holding Co", "substrate": "Paperboard"},
    {"ticker": "PKG", "cik": "0000075677", "name": "Packaging Corp of America", "substrate": "Corrugated & Paper"},
    {"ticker": "IP", "cik": "0000051434", "name": "International Paper Co", "substrate": "Corrugated & Paper"},
    {"ticker": "CCK", "cik": "0001219601", "name": "Crown Holdings Inc", "substrate": "Metal Cans & Transit"},
    {"ticker": "SW", "cik": "0002005951", "name": "Smurfit Westrock plc", "substrate": "Corrugated & Paper"},
    {"ticker": "SON", "cik": "0000091767", "name": "Sonoco Products Co", "substrate": "Mixed Fiber & Rigid"},
    {"ticker": "OI", "cik": "0000812074", "name": "O-I Glass Inc", "substrate": "Glass Containers"},
    {"ticker": "SLGN", "cik": "0000849869", "name": "Silgan Holdings Inc", "substrate": "Metal & Plastic Containers"},
    {"ticker": "GEF", "cik": "0000043920", "name": "Greif Inc", "substrate": "Industrial & Paperboard"},
    {"ticker": "ATR", "cik": "0000896622", "name": "AptarGroup Inc", "substrate": "Dispensing & Plastics"},
]

SEC_CPGS: List[Dict[str, str]] = [
    {"ticker": "KO", "cik": "0000021344", "name": "The Coca-Cola Company", "substrate": "Beverages"},
    {"ticker": "PEP", "cik": "0000077476", "name": "PepsiCo Inc", "substrate": "Beverages & Snacks"},
    {"ticker": "CL", "cik": "0000021665", "name": "Colgate-Palmolive Co", "substrate": "Personal Care"},
    {"ticker": "MDLZ", "cik": "0001103982", "name": "Mondelez International", "substrate": "Confectionery & Snacks"},
    {"ticker": "KDP", "cik": "0001418135", "name": "Keurig Dr Pepper Inc", "substrate": "Beverages"},
    {"ticker": "SBUX", "cik": "0000829224", "name": "Starbucks Corp", "substrate": "Foodservice & Retail"},
    {"ticker": "TGT", "cik": "0000027419", "name": "Target Corp", "substrate": "Retail"},
    {"ticker": "WMT", "cik": "0000104169", "name": "Walmart Inc", "substrate": "Retail"},
    {"ticker": "MKC", "cik": "0000063754", "name": "McCormick & Co", "substrate": "Spices & Seasonings"},
    {"ticker": "COTY", "cik": "0001024305", "name": "Coty Inc", "substrate": "Beauty & Cosmetics"},
]

# EPA NAICS codes covering real US packaging supply chain manufacturing
EPA_PACKAGING_NAICS: Dict[str, str] = {
    "322130": "Paperboard Mills",
    "322120": "Paper Mills",
    "322121": "Paper Mills",
    "327213": "Glass Containers",
    "331315": "Aluminum Sheet & Foil",
    "326112": "Plastics Packaging & Foam",
    "326113": "Plastics Packaging & Foam",
    "326140": "Plastics Packaging & Foam",
    "326150": "Plastics Packaging & Foam",
    "326199": "Plastics Packaging & Foam",
    "325211": "Plastics Resin Mfg",
}

EPA_YEARS = [2019, 2020, 2021, 2022, 2023]
EPA_SECTORS = [5, 6, 7, 8, 14]  # Chemicals, Metals, Pulp & Paper, Minerals (Glass), Other

PARENT_TICKER_RULES: List[Tuple[str, str]] = [
    ("INTERNATIONAL PAPER", "IP"),
    ("SMURFIT", "SW"),
    ("WESTROCK", "SW"),
    ("PACKAGING CORP", "PKG"),
    ("GRAPHIC PACKAGING", "GPK"),
    ("GREIF", "GEF"),
    ("SONOCO", "SON"),
    ("OWENS-ILLINOIS", "OI"),
    ("O-I GLASS", "OI"),
    ("OWENS BROCKWAY", "OI"),
    ("AMCOR", "AMCR"),
    ("BERRY GLOBAL", "AMCR"),
    ("BALL CORP", "BALL"),
    ("CROWN HOLDINGS", "CCK"),
    ("SILGAN", "SLGN"),
    ("APTAR", "ATR"),
]


def _http_get_bytes(url: str, user_agent: str = HTTP_USER_AGENT, retries: int = 3) -> bytes:
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": user_agent})
            with urllib.request.urlopen(req, timeout=45) as resp:
                return resp.read()
        except Exception as exc:
            last_err = exc
            time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed after {retries} retries: {last_err}")


def _http_get_json(url: str, user_agent: str = HTTP_USER_AGENT) -> Any:
    raw = _http_get_bytes(url, user_agent=user_agent)
    return json.loads(raw.decode("utf-8"))


def _safe_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    s = str(val).strip()
    if not s or s.lower() in {"not reported", "n/a", "na", "none", "-", "submitted to the foundation only"}:
        return None
    s = s.replace(",", "").replace("%", "").strip()
    try:
        f = float(s)
        return None if (math.isnan(f) or math.isinf(f)) else f
    except ValueError:
        return None


def _round_or_none(val: Optional[float], digits: int = 2) -> Optional[float]:
    if val is None:
        return None
    return round(float(val), digits)


def _write_json(path: Path, payload: Any, compact: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if compact:
        text = json.dumps(payload, separators=(",", ":"), allow_nan=False)
    else:
        text = json.dumps(payload, indent=2, allow_nan=False)
    path.write_text(text, encoding="utf-8")


# ---------------------------------------------------------------------------
# 1. Ellen MacArthur Foundation Global Commitment 2026
# ---------------------------------------------------------------------------

def fetch_and_parse_emf(refresh: bool = False) -> Dict[str, Any]:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    xlsx_path = RAW_DIR / "emf_2026.xlsx"
    if refresh or not xlsx_path.exists():
        print(f"Downloading EMF 2026 Progress Report sheet -> {xlsx_path}")
        xlsx_path.write_bytes(_http_get_bytes(EMF_2026_URL))

    wb = openpyxl.load_workbook(xlsx_path, data_only=True, read_only=True)
    sheet_name = next((s for s in wb.sheetnames if s.startswith("Packaged goods companies")), None)
    if not sheet_name:
        raise ValueError(f"Expected 'Packaged goods companies*' sheet in {wb.sheetnames}")

    ws = wb[sheet_name]
    all_rows = list(ws.iter_rows(values_only=True))
    header_row = [str(h).strip() if h is not None else "" for h in all_rows[2]]
    col_idx: Dict[str, int] = {name: i for i, name in enumerate(header_row) if name}

    def idx(col_name: str) -> int:
        if col_name not in col_idx:
            raise KeyError(f"Missing expected EMF column header: {col_name!r}")
        return col_idx[col_name]

    c_name = idx("Company name")
    c_cat = idx("Category")
    c_sector = idx("Sector (EMF input)")
    c_url = idx("Organisation's website")
    c_rev = idx("Latest annual revenue range")
    c_hq = idx("HQ location")
    c_gc2030 = idx("GC2030 Signatory")
    c_assurance = idx("Data verification/assurance status")
    c_scope_pct = idx("Percentage of full scope covered")
    c_disclosing_w = idx("Disclosing packaging weight?")
    c_disclosing_p = idx("Disclosing portfolio breakdown?")

    weight_cols: Dict[int, int] = {}
    for yr in range(2018, 2026):
        suffix = "new plastic packaging" if yr <= 2019 else "new packaging"
        weight_cols[yr] = idx(f"{yr} total weight of {suffix} (metric tonnes)")

    pcr_cols: Dict[int, int] = {}
    for yr in range(2018, 2026):
        if yr == 2018:
            pcr_cols[yr] = idx("2018 Post-consumer recycled content 2018 (% of total new plastic packaging weight)")
        else:
            pcr_cols[yr] = idx(f"{yr} Post-consumer recycled content (% of total new plastic packaging weight)")

    d4r_cols: Dict[int, int] = {}
    for yr in range(2020, 2026):
        d4r_cols[yr] = idx(f"{yr} Designed for recycling packaging (% of total new plastic packaging)")

    recyc_cols: Dict[int, int] = {}
    for yr in range(2018, 2026):
        if yr == 2019:
            recyc_cols[yr] = idx("2019 Recyclable packaging (% of total new plastic packaging weight)")
        else:
            recyc_cols[yr] = idx(f"{yr} Recyclable packaging (% total new plastic packaging weight)")

    # 17 EMF resin breakdown % columns grouped cleanly into 6 EPR resin buckets
    bucket_headers: Dict[str, List[str]] = {
        "pet_bottles_pct": [
            "PET Bottles - transparent clear and light blue % of plastic packaging portfolio",
            "PET Bottles - transparent coloured % of plastic packaging portfolio",
        ],
        "pet_thermoforms_other_pct": [
            "PET thermoforms % of plastic packaging portfolio",
            "Other PET rigids % of plastic packaging portfolio",
        ],
        "rigid_hdpe_pp_pct": [
            "HDPE and PP rigid (B2B): reusable crates and pallets % of plastic packaging portfolio",
            "PP rigids % of plastic packaging portfolio",
            "PE rigids (inc. tubes) % of plastic packaging portfolio",
        ],
        "flexible_film_pct": [
            "PE flexible (B2B): Pallet wrap % of plastic packaging portfolio",
            "PE flexible (B2C) % of plastic packaging portfolio",
            "PP flexibles % of plastic packaging portfolio",
            "Other flexibles (inc. multimaterial) % of plastic packaging portfolio",
        ],
        "ps_eps_pvc_other_pct": [
            "PS and XPS rigids % of plastic packaging portfolio",
            "EPS for transport packaging % of plastic packaging portfolio",
            "EPS and XPS in B2C packaging for FMCG % of plastic packaging portfolio",
            "PVC rigids % of plastic packaging portfolio",
            "Other rigids (inc. Multimaterial) % of plastic packaging portfolio",
        ],
        "compostable_pct": [
            "Industrially and home compostable plastics % of plastic packaging portfolio",
        ],
    }
    bucket_indices: Dict[str, List[int]] = {
        k: [idx(h) for h in cols] for k, cols in bucket_headers.items()
    }

    c_baseline_yr = idx("Reduction target baseline year")
    c_baseline_mt = idx("Reduction target baseline weight (metric tonnes)")
    c_virgin_tgt = idx("Virgin reduction target (%) (2025/2030)")
    c_pcr_tgt = idx("Post-consumer recycled content target (%)")
    c_reuse_share = idx("Share of total products volume delivered through reuse systems (material agnostic metric)")

    records: List[Dict[str, Any]] = []
    for row in all_rows[3:]:
        raw_name = row[c_name]
        if not raw_name or not str(raw_name).strip():
            continue
        company_name = str(raw_name).strip()

        history: List[Dict[str, Any]] = []
        for yr in range(2018, 2026):
            w = _safe_float(row[weight_cols[yr]])
            pcr = _safe_float(row[pcr_cols[yr]])
            d4r = _safe_float(row[d4r_cols[yr]]) if yr in d4r_cols else None
            recyc = _safe_float(row[recyc_cols[yr]])
            if w is not None or pcr is not None or d4r is not None:
                history.append(
                    {
                        "year": yr,
                        "weight_mt": round(w, 1) if w is not None else None,
                        "pcr_pct": _round_or_none(pcr, 2),
                        "d4r_pct": _round_or_none(d4r, 2),
                        "recyclable_pct": _round_or_none(recyc, 2),
                    }
                )

        # Treat trailing 0.0 placeholders in later EMF columns as missing when a company
        # previously reported positive values for that metric.
        for metric in ("d4r_pct", "recyclable_pct"):
            seen_positive = False
            for h in history:
                val = h[metric]
                if val is not None:
                    if val > 0.0:
                        seen_positive = True
                    elif val == 0.0 and seen_positive:
                        h[metric] = None

        # Find latest numeric weight & latest PCR/D4R
        latest_w_entry = next(
            (h for h in reversed(history) if h["weight_mt"] is not None), None
        )
        if latest_w_entry is None:
            continue

        latest_pcr = next(
            (h["pcr_pct"] for h in reversed(history) if h["pcr_pct"] is not None), 0.0
        )
        latest_d4r = next(
            (h["d4r_pct"] for h in reversed(history) if h["d4r_pct"] is not None), None
        )
        latest_recyc = next(
            (h["recyclable_pct"] for h in reversed(history) if h["recyclable_pct"] is not None),
            None,
        )

        port_flag = str(row[c_disclosing_p] or "").strip().lower().startswith("yes")
        resin_mix: Optional[Dict[str, float]] = None
        if port_flag:
            raw_mix: Dict[str, float] = {}
            total_share = 0.0
            for bucket, indices in bucket_indices.items():
                s = sum(_safe_float(row[j]) or 0.0 for j in indices)
                raw_mix[bucket] = round(s, 3)
                total_share += s
            if total_share > 0.5:
                # Normalize small rounding drift to 100.00%
                resin_mix = {
                    k: round((v / total_share) * 100.0, 2) for k, v in raw_mix.items()
                }
            else:
                port_flag = False

        sec_meta = EMF_TO_SEC.get(company_name)
        records.append(
            {
                "company_name": company_name,
                "category": str(row[c_cat] or "").strip(),
                "sector": str(row[c_sector] or "").strip() or "Other",
                "hq": str(row[c_hq] or "").strip(),
                "revenue_band": str(row[c_rev] or "").strip(),
                "website": str(row[c_url] or "").strip(),
                "gc2030_signatory": str(row[c_gc2030] or "").strip().lower() == "yes",
                "assurance_status": str(row[c_assurance] or "").strip(),
                "scope_pct": _round_or_none(_safe_float(row[c_scope_pct]), 1),
                "disclosing_weight": str(row[c_disclosing_w] or "").strip().lower().startswith("yes"),
                "ticker": sec_meta["ticker"] if sec_meta else None,
                "sec_cik": sec_meta["cik"] if sec_meta else None,
                "sec_cohort": sec_meta["cohort"] if sec_meta else None,
                "latest_year": latest_w_entry["year"],
                "latest_weight_mt": latest_w_entry["weight_mt"],
                "latest_pcr_pct": latest_pcr,
                "latest_d4r_pct": latest_d4r,
                "latest_recyclable_pct": latest_recyc,
                "baseline_year": int(_safe_float(row[c_baseline_yr])) if _safe_float(row[c_baseline_yr]) else None,
                "baseline_weight_mt": _round_or_none(_safe_float(row[c_baseline_mt]), 1),
                "virgin_reduction_target_pct": _round_or_none(_safe_float(row[c_virgin_tgt]), 1),
                "pcr_target_pct": _round_or_none(_safe_float(row[c_pcr_tgt]), 1),
                "reuse_share_pct": _round_or_none(_safe_float(row[c_reuse_share]), 2),
                "portfolio_disclosed": port_flag,
                "resin_mix": resin_mix,
                "history": history,
            }
        )

    # Sort descending by latest_weight_mt
    records.sort(key=lambda r: float(r["latest_weight_mt"] or 0.0), reverse=True)

    # Ground truth anchor checks
    by_name = {r["company_name"]: r for r in records}
    assert 3_300_000 <= by_name["The Coca-Cola Company"]["latest_weight_mt"] <= 3_500_000
    assert 1_900_000 <= by_name["PepsiCo"]["latest_weight_mt"] <= 2_100_000
    assert 3_600_000 <= by_name["Amcor"]["latest_weight_mt"] <= 3_850_000

    return {
        "source_name": "Ellen MacArthur Foundation Global Commitment 2026 Progress Report",
        "source_url": "https://gc-data.emf.org/",
        "file_url": EMF_2026_URL,
        "company_count": len(records),
        "companies": records,
    }


# ---------------------------------------------------------------------------
# 2. SEC EDGAR CompanyFacts XBRL (10-K / 20-F annual USD)
# ---------------------------------------------------------------------------

REVENUE_TAGS = [
    ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
    ("us-gaap", "Revenues"),
    ("us-gaap", "SalesRevenueNet"),
    ("us-gaap", "SalesRevenueGoodsNet"),
    ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
    ("ifrs-full", "Revenue"),
]

COGS_TAGS = [
    ("us-gaap", "CostOfGoodsAndServicesSold"),
    ("us-gaap", "CostOfRevenue"),
    ("us-gaap", "CostOfGoodsSold"),
    ("us-gaap", "CostOfSales"),
    ("us-gaap", "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization"),
    ("ifrs-full", "CostOfSales"),
]

OP_INC_TAGS = [
    ("us-gaap", "OperatingIncomeLoss"),
    ("ifrs-full", "ProfitLossFromOperatingActivities"),
]

PRETAX_TAGS = [
    ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"),
    ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"),
    ("ifrs-full", "ProfitLossBeforeTax"),
]

INTEREST_TAGS = [
    ("us-gaap", "InterestExpense"),
    ("us-gaap", "InterestExpenseDebt"),
    ("us-gaap", "InterestAndDebtExpense"),
    ("ifrs-full", "FinanceCosts"),
]

NET_INC_TAGS = [
    ("us-gaap", "NetIncomeLoss"),
    ("us-gaap", "ProfitLoss"),
    ("ifrs-full", "ProfitLoss"),
]

DA_TAGS = [
    ("us-gaap", "DepreciationDepletionAndAmortization"),
    ("us-gaap", "DepreciationAndAmortization"),
    ("us-gaap", "DepreciationAmortizationAndAccretionNet"),
    ("us-gaap", "Depreciation"),
    ("ifrs-full", "DepreciationAndAmortisationExpense"),
]

CAPEX_TAGS = [
    ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"),
    ("us-gaap", "PaymentsToAcquireProductiveAssets"),
    ("us-gaap", "PaymentsToAcquireOtherProductiveAssets"),
    ("us-gaap", "CapitalExpendituresIncurredButNotYetPaid"),
    ("ifrs-full", "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities"),
]

DEBT_LT_TAGS = [
    ("us-gaap", "LongTermDebtNoncurrent"),
    ("us-gaap", "LongTermDebtAndCapitalLeaseObligations"),
    ("us-gaap", "LongTermDebt"),
    ("ifrs-full", "NoncurrentFinancialLiabilities"),
]

DEBT_ST_TAGS = [
    ("us-gaap", "LongTermDebtCurrent"),
    ("us-gaap", "ShortTermBorrowings"),
    ("us-gaap", "DebtCurrent"),
    ("us-gaap", "LongTermDebtAndCapitalLeaseObligationsCurrent"),
    ("us-gaap", "CommercialPaper"),
]

EQUITY_TAGS = [
    ("us-gaap", "StockholdersEquity"),
    ("us-gaap", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"),
    ("ifrs-full", "Equity"),
]

CASH_TAGS = [
    ("us-gaap", "CashAndCashEquivalentsAtCarryingValue"),
    ("us-gaap", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"),
    ("ifrs-full", "CashAndCashEquivalents"),
]

TAX_TAGS = [
    ("us-gaap", "IncomeTaxExpenseBenefit"),
    ("ifrs-full", "IncomeTaxExpenseContinuingOperations"),
]

ASSETS_TAGS = [
    ("us-gaap", "Assets"),
    ("ifrs-full", "Assets"),
]

GOODWILL_TAGS = [
    ("us-gaap", "Goodwill"),
    ("ifrs-full", "Goodwill"),
]

INTANG_EX_GW_TAGS = [
    ("us-gaap", "IntangibleAssetsNetExcludingGoodwill"),
    ("ifrs-full", "IntangibleAssetsOtherThanGoodwill"),
]

FINITE_INTANG_TAGS = [
    ("us-gaap", "FiniteLivedIntangibleAssetsNet"),
]

INDEF_INTANG_TAGS = [
    ("us-gaap", "IndefiniteLivedIntangibleAssetsExcludingGoodwill"),
    ("us-gaap", "IndefiniteLivedTrademarks"),
]

INTANG_INC_GW_TAGS = [
    ("us-gaap", "IntangibleAssetsNetIncludingGoodwill"),
]

PPE_NET_TAGS = [
    ("us-gaap", "PropertyPlantAndEquipmentNet"),
    ("us-gaap", "PropertyPlantAndEquipmentAndFinanceLeaseRightOfUseAssetAfterAccumulatedDepreciationAndAmortization"),
    ("ifrs-full", "PropertyPlantAndEquipment"),
]

AMORT_TAGS = [
    ("us-gaap", "AmortizationOfIntangibleAssets"),
]

ANNUAL_FORMS = {"10-K", "10-K/A", "20-F", "20-F/A"}


def _extract_annual_series(
    facts_root: Dict[str, Any],
    tag_candidates: List[Tuple[str, str]],
) -> Dict[int, Dict[str, Any]]:
    by_year: Dict[int, Dict[str, Any]] = {}
    for priority, (taxonomy, tag) in enumerate(tag_candidates):
        node = facts_root.get(taxonomy, {}).get(tag)
        if not node:
            continue
        usd_rows = node.get("units", {}).get("USD", [])
        for item in usd_rows:
            if item.get("form") not in ANNUAL_FORMS:
                continue
            start_s = item.get("start")
            end_s = item.get("end")
            val = item.get("val")
            filed = str(item.get("filed") or "")
            if not start_s or not end_s or val is None:
                continue
            try:
                d_start = datetime.strptime(start_s, "%Y-%m-%d").date()
                d_end = datetime.strptime(end_s, "%Y-%m-%d").date()
            except ValueError:
                continue
            days = (d_end - d_start).days
            if not (330 <= days <= 385):
                continue
            # Retailers ending Jan/Feb report FY belonging to the prior calendar year (e.g. Jan 2026 = FY2025)
            fy = d_end.year - 1 if d_end.month <= 2 else d_end.year
            if not (2019 <= fy <= 2025):
                continue

            existing = by_year.get(fy)
            # Prefer higher priority tag when same filed date or missing; otherwise newer filing of same/higher priority
            cand = {
                "value": float(val),
                "filed": filed,
                "end": end_s,
                "form": item.get("form"),
                "tag": f"{taxonomy}:{tag}",
                "priority": priority,
            }
            if existing is None:
                by_year[fy] = cand
            elif cand["priority"] < existing["priority"] and cand["filed"] >= existing["filed"]:
                by_year[fy] = cand
            elif cand["priority"] == existing["priority"] and cand["filed"] > existing["filed"]:
                by_year[fy] = cand
    return by_year


def _extract_instant_series(
    facts_root: Dict[str, Any],
    tag_candidates: List[Tuple[str, str]],
) -> Dict[int, Dict[str, Any]]:
    by_year: Dict[int, Dict[str, Any]] = {}
    for priority, (taxonomy, tag) in enumerate(tag_candidates):
        node = facts_root.get(taxonomy, {}).get(tag)
        if not node:
            continue
        usd_rows = node.get("units", {}).get("USD", [])
        for item in usd_rows:
            if item.get("form") not in ANNUAL_FORMS:
                continue
            end_s = item.get("end")
            val = item.get("val")
            filed = str(item.get("filed") or "")
            if not end_s or val is None:
                continue
            try:
                d_end = datetime.strptime(end_s, "%Y-%m-%d").date()
            except ValueError:
                continue
            fy = d_end.year - 1 if d_end.month <= 2 else d_end.year
            if not (2019 <= fy <= 2025):
                continue

            existing = by_year.get(fy)
            cand = {
                "value": float(val),
                "filed": filed,
                "end": end_s,
                "form": item.get("form"),
                "tag": f"{taxonomy}:{tag}",
                "priority": priority,
            }
            if existing is None:
                by_year[fy] = cand
            elif cand["priority"] < existing["priority"] and cand["filed"] >= existing["filed"]:
                by_year[fy] = cand
            elif cand["priority"] == existing["priority"] and cand["filed"] > existing["filed"]:
                by_year[fy] = cand
    return by_year


def _fetch_sec_company(meta: Dict[str, str], cohort: str) -> Optional[Dict[str, Any]]:
    cik = meta["cik"]
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
    data = _http_get_json(url, user_agent=SEC_USER_AGENT)
    time.sleep(0.18)

    facts = data.get("facts", {})
    rev_map = _extract_annual_series(facts, REVENUE_TAGS)
    cogs_map = _extract_annual_series(facts, COGS_TAGS)
    op_map = _extract_annual_series(facts, OP_INC_TAGS)
    pretax_map = _extract_annual_series(facts, PRETAX_TAGS)
    int_map = _extract_annual_series(facts, INTEREST_TAGS)
    ni_map = _extract_annual_series(facts, NET_INC_TAGS)
    da_map = _extract_annual_series(facts, DA_TAGS)
    capex_map = _extract_annual_series(facts, CAPEX_TAGS)
    tax_map = _extract_annual_series(facts, TAX_TAGS)
    debt_lt_map = _extract_instant_series(facts, DEBT_LT_TAGS)
    debt_st_map = _extract_instant_series(facts, DEBT_ST_TAGS)
    equity_map = _extract_instant_series(facts, EQUITY_TAGS)
    cash_map = _extract_instant_series(facts, CASH_TAGS)
    assets_map = _extract_instant_series(facts, ASSETS_TAGS)
    gw_map = _extract_instant_series(facts, GOODWILL_TAGS)
    int_ex_map = _extract_instant_series(facts, INTANG_EX_GW_TAGS)
    int_fin_map = _extract_instant_series(facts, FINITE_INTANG_TAGS)
    int_ind_map = _extract_instant_series(facts, INDEF_INTANG_TAGS)
    int_inc_map = _extract_instant_series(facts, INTANG_INC_GW_TAGS)
    ppe_map = _extract_instant_series(facts, PPE_NET_TAGS)
    amort_map = _extract_annual_series(facts, AMORT_TAGS)

    years = sorted(set(rev_map.keys()) | set(op_map.keys()) | set(pretax_map.keys()))
    annuals: List[Dict[str, Any]] = []
    for fy in years:
        rev_item = rev_map.get(fy)
        op_item = op_map.get(fy)
        pretax_item = pretax_map.get(fy)
        int_item = int_map.get(fy)
        cogs_item = cogs_map.get(fy)
        ni_item = ni_map.get(fy)
        da_item = da_map.get(fy)
        capex_item = capex_map.get(fy)
        tax_item = tax_map.get(fy)
        dlt_item = debt_lt_map.get(fy)
        dst_item = debt_st_map.get(fy)
        eq_item = equity_map.get(fy)
        cash_item = cash_map.get(fy)
        assets_item = assets_map.get(fy)
        gw_item = gw_map.get(fy)
        int_ex_item = int_ex_map.get(fy)
        int_fin_item = int_fin_map.get(fy)
        int_ind_item = int_ind_map.get(fy)
        int_inc_item = int_inc_map.get(fy)
        ppe_item = ppe_map.get(fy)
        amort_item = amort_map.get(fy)

        rev = rev_item["value"] if rev_item else None
        cogs = cogs_item["value"] if cogs_item else None
        if op_item is not None:
            op_inc = op_item["value"]
            op_source = "reported"
        elif pretax_item is not None and int_item is not None:
            op_inc = pretax_item["value"] + int_item["value"]
            op_source = "ebit_derived"
        else:
            op_inc = None
            op_source = "missing"
        ni = ni_item["value"] if ni_item else None
        if rev is None and op_inc is None:
            continue

        da_val = da_item["value"] if da_item else None
        capex_val = abs(capex_item["value"]) if capex_item else None
        ebitda_val = (op_inc + da_val) if (op_inc is not None and da_val is not None) else None

        tot_debt = (
            (dlt_item["value"] if dlt_item else 0.0) + (dst_item["value"] if dst_item else 0.0)
            if (dlt_item is not None or dst_item is not None)
            else None
        )
        eq_val = eq_item["value"] if eq_item else None
        cash_val = cash_item["value"] if cash_item else 0.0
        assets_val = assets_item["value"] if assets_item else None
        gw_val = gw_item["value"] if gw_item else 0.0
        i_ex = int_ex_item["value"] if int_ex_item else 0.0
        i_fin = int_fin_item["value"] if int_fin_item else 0.0
        i_ind = int_ind_item["value"] if int_ind_item else 0.0
        i_inc = int_inc_item["value"] if int_inc_item else 0.0
        intang_ex_gw = max(i_ex, i_fin + i_ind)
        if i_inc > gw_val + intang_ex_gw:
            intang_ex_gw = i_inc - gw_val
        ppe_val = ppe_item["value"] if ppe_item else None
        amort_val = amort_item["value"] if amort_item else 0.0

        inv_cap = ((tot_debt or 0.0) + eq_val - cash_val) if eq_val is not None else None
        tang_ic = (inv_cap - gw_val - intang_ex_gw) if inv_cap is not None else None
        if tax_item is not None and pretax_item is not None and pretax_item["value"] > 0:
            etr = max(0.0, min(0.35, tax_item["value"] / pretax_item["value"]))
        else:
            etr = 0.21
        nopat = (op_inc * (1.0 - etr)) if op_inc is not None else None
        ebita_val = (op_inc + amort_val) if op_inc is not None else None

        anchor = rev_item or op_item or pretax_item
        gross_margin_pct = (
            round(((rev - cogs) / rev) * 100.0, 2)
            if (rev and cogs is not None and rev > 0)
            else None
        )
        op_margin_pct = (
            round((op_inc / rev) * 100.0, 2)
            if (rev and op_inc is not None and rev > 0)
            else None
        )
        net_margin_pct = (
            round((ni / rev) * 100.0, 2)
            if (rev and ni is not None and rev > 0)
            else None
        )
        ebitda_margin_pct = (
            round((ebitda_val / rev) * 100.0, 2)
            if (rev and ebitda_val is not None and rev > 0)
            else None
        )
        da_pct_rev = (
            round((da_val / rev) * 100.0, 2)
            if (rev and da_val is not None and rev > 0)
            else None
        )
        capex_pct_rev = (
            round((capex_val / rev) * 100.0, 2)
            if (rev and capex_val is not None and rev > 0)
            else None
        )
        roic_pct = (
            round((nopat / inv_cap) * 100.0, 2)
            if (nopat is not None and inv_cap is not None and inv_cap > 0)
            else None
        )
        roa_ebit_pct = (
            round((op_inc / assets_val) * 100.0, 2)
            if (op_inc is not None and assets_val is not None and assets_val > 0)
            else None
        )
        gw_intangibles_pct_assets = (
            round(((gw_val + intang_ex_gw) / assets_val) * 100.0, 2)
            if (assets_val is not None and assets_val > 0)
            else None
        )
        rotic_pct = (
            round((nopat / tang_ic) * 100.0, 2)
            if (nopat is not None and tang_ic is not None and tang_ic > 0)
            else None
        )
        ebita_to_tangible_ic_pct = (
            round((ebita_val / tang_ic) * 100.0, 2)
            if (ebita_val is not None and tang_ic is not None and tang_ic > 0)
            else None
        )
        ebit_to_net_ppe_pct = (
            round((op_inc / ppe_val) * 100.0, 2)
            if (op_inc is not None and ppe_val is not None and ppe_val > 0)
            else None
        )
        annuals.append(
            {
                "fiscal_year": fy,
                "period_end": anchor["end"],
                "form": anchor["form"],
                "filed": anchor["filed"],
                "revenue_usd": round(rev, 0) if rev is not None else None,
                "cogs_usd": round(cogs, 0) if cogs is not None else None,
                "operating_income_usd": round(op_inc, 0) if op_inc is not None else None,
                "operating_income_source": op_source,
                "net_income_usd": round(ni, 0) if ni is not None else None,
                "depreciation_amortization_usd": round(da_val, 0) if da_val is not None else None,
                "intangibles_amortization_usd": round(amort_val, 0),
                "ebitda_usd": round(ebitda_val, 0) if ebitda_val is not None else None,
                "capex_usd": round(capex_val, 0) if capex_val is not None else None,
                "total_debt_usd": round(tot_debt, 0) if tot_debt is not None else None,
                "stockholders_equity_usd": round(eq_val, 0) if eq_val is not None else None,
                "cash_usd": round(cash_val, 0) if cash_item is not None else None,
                "goodwill_usd": round(gw_val, 0),
                "intangibles_ex_goodwill_usd": round(intang_ex_gw, 0),
                "net_ppe_usd": round(ppe_val, 0) if ppe_val is not None else None,
                "invested_capital_usd": round(inv_cap, 0) if inv_cap is not None else None,
                "tangible_invested_capital_usd": round(tang_ic, 0) if tang_ic is not None else None,
                "total_assets_usd": round(assets_val, 0) if assets_val is not None else None,
                "gross_margin_pct": gross_margin_pct,
                "operating_margin_pct": op_margin_pct,
                "ebitda_margin_pct": ebitda_margin_pct,
                "da_pct_rev": da_pct_rev,
                "capex_pct_rev": capex_pct_rev,
                "roic_pct": roic_pct,
                "rotic_pct": rotic_pct,
                "ebita_to_tangible_ic_pct": ebita_to_tangible_ic_pct,
                "gw_intangibles_pct_assets": gw_intangibles_pct_assets,
                "ebit_to_net_ppe_pct": ebit_to_net_ppe_pct,
                "roa_ebit_pct": roa_ebit_pct,
                "net_margin_pct": net_margin_pct,
            }
        )

    if not annuals:
        print(f"WARNING: No USD annual facts extracted for {meta['ticker']} ({cik})")
        return None

    latest = annuals[-1]
    if latest["revenue_usd"] is None or latest["operating_income_usd"] is None:
        print(
            f"WARNING: Incomplete latest FY{latest['fiscal_year']} for {meta['ticker']}: rev={latest['revenue_usd']} op={latest['operating_income_usd']}"
        )

    return {
        "ticker": meta["ticker"],
        "cik": cik,
        "entity_name": data.get("entityName") or meta["name"],
        "display_name": meta["name"],
        "cohort": cohort,
        "substrate": meta["substrate"],
        "filing_url": f"https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK={cik}&type=10-K",
        "latest_fy": latest["fiscal_year"],
        "latest_filed": latest["filed"],
        "annuals": annuals,
    }


def fetch_sec_financials() -> Dict[str, Any]:
    companies: List[Dict[str, Any]] = []
    for meta in SEC_CONVERTERS:
        print(f"Fetching SEC XBRL 10-K facts for converter {meta['ticker']} ({meta['cik']})")
        rec = _fetch_sec_company(meta, cohort="converter")
        if rec:
            companies.append(rec)
    for meta in SEC_CPGS:
        print(f"Fetching SEC XBRL 10-K facts for CPG {meta['ticker']} ({meta['cik']})")
        rec = _fetch_sec_company(meta, cohort="cpg")
        if rec:
            companies.append(rec)

    return {
        "source_name": "SEC EDGAR XBRL CompanyFacts API (10-K / 20-F)",
        "source_url": "https://data.sec.gov/api/xbrl/companyfacts/",
        "company_count": len(companies),
        "companies": companies,
    }


# ---------------------------------------------------------------------------
# 3. US EPA GHGRP Packaging Facilities (2019-2023)
# ---------------------------------------------------------------------------

def _fetch_epa_paginated(base_url: str, page_size: int = 10000) -> List[Dict[str, Any]]:
    all_items: List[Dict[str, Any]] = []
    start = 0
    while True:
        end = start + page_size - 1
        url = f"{base_url}/ROWS/{start}:{end}/JSON"
        batch = _http_get_json(url)
        if not isinstance(batch, list) or len(batch) == 0:
            break
        all_items.extend(batch)
        if len(batch) < page_size:
            break
        start += page_size
        time.sleep(0.12)
    return all_items


def _match_converter_ticker(parent_company: str) -> Optional[str]:
    upper = parent_company.upper()
    for needle, ticker in PARENT_TICKER_RULES:
        if needle in upper:
            return ticker
    return None


def fetch_epa_facilities() -> Dict[str, Any]:
    # 1. Fetch facility dimensions for packaging NAICS codes across 2019..2023
    fac_records: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for yr in EPA_YEARS:
        for naics, sector_label in EPA_PACKAGING_NAICS.items():
            url = f"https://data.epa.gov/efservice/PUB_DIM_FACILITY/NAICS_CODE/{naics}/YEAR/{yr}"
            rows = _fetch_epa_paginated(url)
            for r in rows:
                fid = r.get("facility_id")
                if fid is None:
                    continue
                fid_int = int(fid)
                key = (fid_int, yr)
                if key not in fac_records:
                    parent = str(r.get("parent_company") or "").strip()
                    fac_records[key] = {
                        "facility_id": fid_int,
                        "year": yr,
                        "facility_name": str(r.get("facility_name") or "").strip(),
                        "parent_company": parent,
                        "converter_ticker": _match_converter_ticker(parent),
                        "city": str(r.get("city") or "").strip(),
                        "state": str(r.get("state") or "").strip(),
                        "naics_code": str(r.get("naics_code") or naics),
                        "sector_label": sector_label,
                        "latitude": _safe_float(r.get("latitude")),
                        "longitude": _safe_float(r.get("longitude")),
                    }
            time.sleep(0.08)

    needed_fids = {fid for (fid, _) in fac_records.keys()}
    print(f"EPA GHGRP matched {len(needed_fids)} unique US packaging-chain facilities across 2019-2023")

    # 2. Fetch emissions for relevant sectors & years, separating fossil CO2e from BIO-CO2 (gas_id == 8)
    emissions_agg: Dict[Tuple[int, int], Dict[str, float]] = {}
    for yr in EPA_YEARS:
        for sid in EPA_SECTORS:
            url = f"https://data.epa.gov/efservice/PUB_FACTS_SECTOR_GHG_EMISSION/SECTOR_ID/{sid}/YEAR/{yr}"
            rows = _fetch_epa_paginated(url)
            for r in rows:
                fid = r.get("facility_id")
                if fid is None:
                    continue
                fid_int = int(fid)
                if fid_int not in needed_fids:
                    continue
                val = _safe_float(r.get("co2e_emission")) or 0.0
                gas_id = int(r.get("gas_id") or 0)
                key = (fid_int, yr)
                cur = emissions_agg.setdefault(key, {"fossil": 0.0, "biogenic": 0.0})
                if gas_id == 8:
                    cur["biogenic"] += val
                else:
                    cur["fossil"] += val
            time.sleep(0.08)

    # Combine facility metadata + emissions (excluding 0-emission inactive/non-reporting sites)
    yearly_facilities: List[Dict[str, Any]] = []
    by_fid_yr: Dict[Tuple[int, int], Dict[str, Any]] = {}
    for (fid_int, yr), meta in fac_records.items():
        em = emissions_agg.get((fid_int, yr), {"fossil": 0.0, "biogenic": 0.0})
        fossil_val = round(em["fossil"], 1)
        bio_val = round(em["biogenic"], 1)
        if fossil_val <= 0.0 and bio_val <= 0.0:
            continue
        row = {
            **meta,
            "fossil_co2e_mt": fossil_val,
            "biogenic_co2_mt": bio_val,
        }
        yearly_facilities.append(row)
        by_fid_yr[(fid_int, yr)] = row

    latest_yr = max(EPA_YEARS)
    prev_yr = latest_yr - 1
    latest_facilities: List[Dict[str, Any]] = []
    for (fid_int, yr), row in by_fid_yr.items():
        if yr != latest_yr:
            continue
        prev = by_fid_yr.get((fid_int, prev_yr))
        yoy_pct = None
        if prev and prev["fossil_co2e_mt"] > 0:
            yoy_pct = round(((row["fossil_co2e_mt"] - prev["fossil_co2e_mt"]) / prev["fossil_co2e_mt"]) * 100.0, 1)
        latest_facilities.append({**row, "yoy_fossil_pct": yoy_pct})

    latest_facilities.sort(key=lambda r: float(r["fossil_co2e_mt"]), reverse=True)

    # Rollup by sector/year
    sector_map: Dict[Tuple[int, str], Dict[str, Any]] = {}
    conv_map: Dict[Tuple[int, str], Dict[str, Any]] = {}
    for row in yearly_facilities:
        sk = (row["year"], row["sector_label"])
        sc = sector_map.setdefault(
            sk,
            {"year": row["year"], "sector_label": row["sector_label"], "facility_count": 0, "fossil_co2e_mt": 0.0, "biogenic_co2_mt": 0.0},
        )
        sc["facility_count"] += 1
        sc["fossil_co2e_mt"] += row["fossil_co2e_mt"]
        sc["biogenic_co2_mt"] += row["biogenic_co2_mt"]

        if row["converter_ticker"]:
            ck = (row["year"], row["converter_ticker"])
            cc = conv_map.setdefault(
                ck,
                {"year": row["year"], "converter_ticker": row["converter_ticker"], "facility_count": 0, "fossil_co2e_mt": 0.0, "biogenic_co2_mt": 0.0},
            )
            cc["facility_count"] += 1
            cc["fossil_co2e_mt"] += row["fossil_co2e_mt"]
            cc["biogenic_co2_mt"] += row["biogenic_co2_mt"]

    yearly_by_sector = [
        {**v, "fossil_co2e_mt": round(v["fossil_co2e_mt"], 1), "biogenic_co2_mt": round(v["biogenic_co2_mt"], 1)}
        for v in sorted(sector_map.values(), key=lambda x: (x["year"], x["sector_label"]))
    ]
    yearly_by_converter = [
        {**v, "fossil_co2e_mt": round(v["fossil_co2e_mt"], 1), "biogenic_co2_mt": round(v["biogenic_co2_mt"], 1)}
        for v in sorted(conv_map.values(), key=lambda x: (x["year"], x["converter_ticker"]))
    ]

    return {
        "source_name": "US EPA GHGRP Envirofacts (PUB_DIM_FACILITY + PUB_FACTS_SECTOR_GHG_EMISSION)",
        "source_url": "https://data.epa.gov/efservice/",
        "latest_year": latest_yr,
        "facility_count": len(latest_facilities),
        "facilities": latest_facilities,
        "yearly_by_sector": yearly_by_sector,
        "yearly_by_converter": yearly_by_converter,
    }


# ---------------------------------------------------------------------------
# 4. Statutory US EPR Plastic Resin Schedules & DuckDB Catalog
# ---------------------------------------------------------------------------

def build_resin_epr_rates() -> Dict[str, Any]:
    # Reuse the PDF-parsed CAA 2027 resin schedule if present; otherwise compute from the same CAA 2027 values.
    existing = OUT_DIR / "resin_epr_rates.json"
    if existing.exists():
        return json.loads(existing.read_text(encoding="utf-8"))
    from scripts.fetch_caa_epr_schedules import main as _fetch_caa
    _fetch_caa()
    return json.loads(existing.read_text(encoding="utf-8"))


def build_duckdb_and_catalog(
    emf_payload: Dict[str, Any],
    sec_payload: Dict[str, Any],
    epa_payload: Dict[str, Any],
) -> Dict[str, Any]:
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
        for c in emf_payload["companies"]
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
        for c in emf_payload["companies"]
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
        }
        for c in sec_payload["companies"]
        for a in c["annuals"]
    ]
    epa_fac_rows = epa_payload["facilities"]
    epa_sec_rows = epa_payload["yearly_by_sector"]

    df_emf = pd.DataFrame(emf_rows)
    df_emf_hist = pd.DataFrame(emf_hist_rows)
    df_sec = pd.DataFrame(sec_rows)
    df_epa_fac = pd.DataFrame(epa_fac_rows)
    df_epa_sec = pd.DataFrame(epa_sec_rows)

    conn = duckdb.connect(str(DB_PATH))
    catalog_tables: List[Dict[str, Any]] = []
    try:
        conn.register("v_emf", df_emf)
        conn.register("v_emf_hist", df_emf_hist)
        conn.register("v_sec", df_sec)
        conn.register("v_epa_fac", df_epa_fac)
        conn.register("v_epa_sec", df_epa_sec)

        conn.execute("CREATE TABLE emf_cpg_signatories AS SELECT * FROM v_emf")
        conn.execute("CREATE TABLE emf_cpg_history AS SELECT * FROM v_emf_hist")
        conn.execute("CREATE TABLE sec_company_financials AS SELECT * FROM v_sec")
        conn.execute("CREATE TABLE epa_ghgrp_facilities AS SELECT * FROM v_epa_fac")
        conn.execute("CREATE TABLE epa_ghgrp_yearly_sector AS SELECT * FROM v_epa_sec")

        for tbl in [
            "emf_cpg_signatories",
            "emf_cpg_history",
            "sec_company_financials",
            "epa_ghgrp_facilities",
            "epa_ghgrp_yearly_sector",
        ]:
            row_count = int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            desc_df = conn.execute(f"DESCRIBE {tbl}").fetchdf()
            sample_df = conn.execute(f"SELECT * FROM {tbl} LIMIT 5").fetchdf()
            cols = []
            for cr in desc_df.itertuples(index=False):
                cname = str(cr.column_name)
                ctype = str(cr.column_type)
                null_cnt = int(conn.execute(f'SELECT COUNT(*) FROM {tbl} WHERE "{cname}" IS NULL').fetchone()[0])
                cols.append(
                    {
                        "name": cname,
                        "type": ctype,
                        "null_count": null_cnt,
                        "null_pct": round((null_cnt / row_count) * 100.0, 2) if row_count > 0 else 0.0,
                    }
                )
            sample_rows = []
            for rec in sample_df.to_dict(orient="records"):
                clean = {}
                for k, v in rec.items():
                    if v is None or (isinstance(v, float) and math.isnan(v)):
                        clean[k] = None
                    elif hasattr(v, "item"):
                        clean[k] = v.item()
                    else:
                        clean[k] = v
                sample_rows.append(clean)
            catalog_tables.append(
                {
                    "name": tbl,
                    "row_count": row_count,
                    "column_count": len(cols),
                    "columns": cols,
                    "sample_rows": sample_rows,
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
                "name": emf_payload["source_name"],
                "scope": "Global brand owners, retailers, and packaging producers (>10k MT plastic or >$500M rev)",
                "period": "2018-2025",
                "record_count": emf_payload["company_count"],
                "url": EMF_2026_URL,
                "portal_url": "https://gc-data.emf.org/",
            },
            {
                "id": "sec_edgar",
                "name": sec_payload["source_name"],
                "scope": "22 NYSE/Nasdaq packaging converters & public CPG issuers (10-K / 20-F annual USD)",
                "period": "2019-2025",
                "record_count": len(sec_rows),
                "url": "https://data.sec.gov/api/xbrl/companyfacts/",
                "portal_url": "https://www.sec.gov/edgar/searchedgar/companysearch",
            },
            {
                "id": "epa_ghgrp",
                "name": epa_payload["source_name"],
                "scope": "US facilities emitting >=25k MT CO2e across paperboard, paper, glass, aluminum sheet, plastics & resin NAICS",
                "period": "2019-2023",
                "record_count": epa_payload["facility_count"],
                "url": "https://data.epa.gov/efservice/",
                "portal_url": "https://ghgdata.epa.gov/ghgp/main.do",
            },
            {
                "id": "us_epr_schedules",
                "name": "Public US Statutory EPR Plastic Schedules",
                "scope": "Oregon CAA 2026, Colorado CAA 2026, California SB 54 modeled stack, and 3-state blend across 6 EMF resin buckets",
                "period": "2026 Reference",
                "record_count": 4,
                "url": "https://circularactionalliance.org/",
                "portal_url": "https://calrecycle.ca.gov/packaging/packaging-epr/",
            },
        ],
        "table_count": len(catalog_tables),
        "tables": catalog_tables,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-emf", action="store_true", help="Re-download EMF 2026 workbook")
    parser.add_argument("--skip-epa", action="store_true", help="Reuse cached web/public/data/real/epa_facilities.json")
    args = parser.parse_args()

    emf_payload = fetch_and_parse_emf(refresh=args.refresh_emf)
    sec_payload = fetch_sec_financials()
    epa_cache = OUT_DIR / "epa_facilities.json"
    if args.skip_epa and epa_cache.exists():
        print(f"Reusing cached EPA GHGRP dataset -> {epa_cache}")
        epa_payload = json.loads(epa_cache.read_text(encoding="utf-8"))
        raw_facs = epa_payload.get("facilities") or []
        inactive_facs = [
            f
            for f in raw_facs
            if (float(f.get("fossil_co2e_mt") or 0.0) <= 0.0 and float(f.get("biogenic_co2_mt") or 0.0) <= 0.0)
        ]
        if inactive_facs:
            active_facs = [
                f
                for f in raw_facs
                if (float(f.get("fossil_co2e_mt") or 0.0) > 0.0 or float(f.get("biogenic_co2_mt") or 0.0) > 0.0)
            ]
            latest_yr = int(epa_payload.get("latest_year") or 2023)
            removed_by_sector: Dict[str, int] = {}
            removed_by_conv: Dict[str, int] = {}
            for f in inactive_facs:
                sl = str(f.get("sector_label") or "")
                removed_by_sector[sl] = removed_by_sector.get(sl, 0) + 1
                ct = str(f.get("converter_ticker") or "")
                if ct:
                    removed_by_conv[ct] = removed_by_conv.get(ct, 0) + 1
            for s in epa_payload.get("yearly_by_sector") or []:
                if int(s.get("year") or 0) == latest_yr:
                    s["facility_count"] = max(0, int(s["facility_count"]) - removed_by_sector.get(str(s.get("sector_label") or ""), 0))
            for c in epa_payload.get("yearly_by_converter") or []:
                if int(c.get("year") or 0) == latest_yr:
                    c["facility_count"] = max(0, int(c["facility_count"]) - removed_by_conv.get(str(c.get("converter_ticker") or ""), 0))
            epa_payload["facilities"] = active_facs
            epa_payload["facility_count"] = len(active_facs)
            print(f"Filtered {len(inactive_facs)} zero-emission EPA GHGRP facilities -> {len(active_facs)} active")
    else:
        epa_payload = fetch_epa_facilities()
    resin_rates = build_resin_epr_rates()
    catalog_payload = build_duckdb_and_catalog(emf_payload, sec_payload, epa_payload)

    _write_json(OUT_DIR / "emf_cpg.json", emf_payload)
    _write_json(OUT_DIR / "sec_financials.json", sec_payload)
    _write_json(OUT_DIR / "epa_facilities.json", epa_payload)
    _write_json(OUT_DIR / "resin_epr_rates.json", resin_rates, compact=False)
    _write_json(OUT_DIR / "sources_catalog.json", catalog_payload)

    print("\n=== Ingestion Summary ===")
    print(f"EMF 2026 disclosing companies: {emf_payload['company_count']}")
    print(f"SEC EDGAR issuers extracted:   {sec_payload['company_count']}")
    print(f"EPA GHGRP 2023 US facilities:  {epa_payload['facility_count']}")
    print(f"Output directory:              {OUT_DIR}")


if __name__ == "__main__":
    main()
