"""Offline verification tests for committed real datasets and CPG EPR benchmark math."""

from __future__ import annotations

import json
import math
from pathlib import Path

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
    catalog = json.loads((REAL_DIR / "sources_catalog.json").read_text(encoding="utf-8"))

    for payload in (emf, sec, epa, rates, catalog):
        _assert_no_nan(payload)

    assert emf["company_count"] >= 60
    assert sec["company_count"] >= 20
    assert epa["facility_count"] >= 300
    assert epa["latest_year"] == 2023
    assert catalog["table_count"] == 5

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
        emf["companies"], sec["companies"], rates, "oregon_2026", 30.0, True, True
    )
    res_60 = calculate_cpg_epr_exposure(
        emf["companies"], sec["companies"], rates, "oregon_2026", 60.0, True, True
    )
    by_name_30 = {r["company_name"]: r for r in res_30}
    by_name_60 = {r["company_name"]: r for r in res_60}

    ko_30 = by_name_30["The Coca-Cola Company"]
    ko_60 = by_name_60["The Coca-Cola Company"]
    assert ko_30["ticker"] == "KO"
    assert ko_30["method"] == "17-Resin Mix"
    # Coca-Cola is ~99.94% PET bottles ($0.24/lb) -> weighted base near $0.24
    assert 0.23 <= ko_30["weighted_base_rate_per_lb"] <= 0.25
    assert abs(ko_60["modeled_epr_fee_usd"] - 2.0 * ko_30["modeled_epr_fee_usd"]) < 5.0

    # Mondelez does not disclose 17-resin breakdown -> Blended fallback ($0.38/lb)
    mdlz = by_name_30["Mondelez International"]
    assert mdlz["ticker"] == "MDLZ"
    assert mdlz["method"] == "Blended Plastic"
    assert mdlz["weighted_base_rate_per_lb"] == 0.38
