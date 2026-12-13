"""Real-data benchmark calculations linking EMF Global Commitment and SEC 10-K filings."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Sequence

from packagingco_insights.analysis.epr_economics import (
    KG_TO_LB,
    compute_eco_modulation_factor,
)


def calculate_cpg_epr_exposure(
    emf_companies: Sequence[Mapping[str, Any]],
    sec_companies: Sequence[Mapping[str, Any]],
    resin_rates: Mapping[str, Any],
    jurisdiction: str = "california_2027",
    covered_share_pct: float = 30.0,
    apply_eco_mod: bool = True,
    use_resin_mix: bool = True,
) -> List[Dict[str, Any]]:
    """Compute statutory EPR dues across real EMF signatories matched with SEC 10-K data."""
    schedules = resin_rates.get("schedules", {})
    if jurisdiction not in schedules:
        raise ValueError(f"Unknown jurisdiction '{jurisdiction}'")
    sched_rates: Mapping[str, float] = schedules[jurisdiction]["rates_per_lb"]
    buckets: Sequence[Mapping[str, str]] = resin_rates.get("buckets", [])
    blended_rate = float(sched_rates["blended_plastic"])

    # Index SEC financials by exact fiscal year + latest fallback per ticker
    sec_latest_by_ticker: Dict[str, Dict[str, Any]] = {}
    sec_by_ticker_year: Dict[tuple, Dict[str, Any]] = {}
    for comp in sec_companies:
        annuals = comp.get("annuals") or []
        if not annuals:
            continue
        sorted_annuals = sorted(annuals, key=lambda a: int(a["fiscal_year"]))
        latest = sorted_annuals[-1]
        sec_latest_by_ticker[str(comp["ticker"])] = {
            "fiscal_year": int(latest["fiscal_year"]),
            "revenue_usd": latest.get("revenue_usd"),
            "operating_income_usd": latest.get("operating_income_usd"),
            "operating_margin_pct": latest.get("operating_margin_pct"),
            "filing_url": comp.get("filing_url"),
        }
        for ann in sorted_annuals:
            sec_by_ticker_year[(str(comp["ticker"]), int(ann["fiscal_year"]))] = {
                "fiscal_year": int(ann["fiscal_year"]),
                "revenue_usd": ann.get("revenue_usd"),
                "operating_income_usd": ann.get("operating_income_usd"),
                "operating_margin_pct": ann.get("operating_margin_pct"),
                "filing_url": comp.get("filing_url"),
            }

    share = max(0.0, min(1.0, float(covered_share_pct) / 100.0))
    rows: List[Dict[str, Any]] = []

    for c in emf_companies:
        total_mt = float(c.get("latest_weight_mt") or 0.0)
        if total_mt <= 0:
            continue

        covered_weight_mt = total_mt * share
        covered_weight_lb = covered_weight_mt * 1000.0 * KG_TO_LB

        resin_mix = c.get("resin_mix")
        port_disclosed = bool(c.get("portfolio_disclosed")) and isinstance(resin_mix, Mapping)

        if use_resin_mix and port_disclosed:
            weighted_rate = 0.0
            for b in buckets:
                pct = float(resin_mix.get(b["key"], 0.0) or 0.0)
                rate = float(sched_rates.get(b["rate_key"], blended_rate))
                weighted_rate += (pct / 100.0) * rate
            method = "17-Resin Mix"
        else:
            weighted_rate = blended_rate
            method = "Blended Plastic"

        pcr_pct = float(c.get("latest_pcr_pct") or 0.0)
        d4r_raw = c.get("latest_d4r_pct")
        rec_raw = c.get("latest_recyclable_pct")
        recyclability_proxy = float(
            d4r_raw if d4r_raw is not None else (rec_raw if rec_raw is not None else 50.0)
        )

        raw_eco = (
            compute_eco_modulation_factor(pcr_pct, recyclability_proxy)
            if (
                apply_eco_mod
                and weighted_rate > 0.0
                and jurisdiction not in {"colorado_2027", "washington_2027_early"}
            )
            else 1.0
        )
        fixed_surcharge = (
            0.29
            if jurisdiction == "california_2027"
            else (0.2303 if jurisdiction == "multi_state_us_mix" else 0.0)
        )
        if fixed_surcharge > 0.0 and weighted_rate > 0.0 and raw_eco != 1.0:
            non_mod = min(weighted_rate, fixed_surcharge)
            eff_rate = non_mod + max(0.0, weighted_rate - non_mod) * raw_eco
            eco_mod = eff_rate / weighted_rate
        else:
            eco_mod = raw_eco
            eff_rate = weighted_rate * eco_mod
        fee_usd = covered_weight_lb * eff_rate

        ticker = c.get("ticker")
        target_yr = int(c["latest_year"])
        fin = (
            (sec_by_ticker_year.get((str(ticker), target_yr)) or sec_latest_by_ticker.get(str(ticker)))
            if ticker
            else None
        )
        rev_usd = fin.get("revenue_usd") if fin else None
        op_inc_usd = fin.get("operating_income_usd") if fin else None

        epr_bps = (fee_usd / float(rev_usd)) * 10000.0 if rev_usd and rev_usd > 0 else None
        epr_pct_op = (
            (fee_usd / float(op_inc_usd)) * 100.0
            if op_inc_usd and op_inc_usd > 0
            else None
        )

        rows.append(
            {
                "company_name": c["company_name"],
                "category": c.get("category", ""),
                "sector": c.get("sector", ""),
                "hq": c.get("hq", ""),
                "ticker": ticker,
                "sec_cohort": c.get("sec_cohort"),
                "latest_year": int(c["latest_year"]),
                "total_weight_mt": round(total_mt, 1),
                "covered_weight_mt": round(covered_weight_mt, 1),
                "covered_weight_lb": round(covered_weight_lb, 1),
                "latest_pcr_pct": round(pcr_pct, 2),
                "latest_d4r_pct": round(float(d4r_raw), 2) if d4r_raw is not None else None,
                "portfolio_disclosed": port_disclosed,
                "method": method,
                "weighted_base_rate_per_lb": round(weighted_rate, 4),
                "eco_mod_factor": round(eco_mod, 4),
                "effective_rate_per_lb": round(eff_rate, 4),
                "modeled_epr_fee_usd": round(fee_usd, 2),
                "fiscal_year": fin["fiscal_year"] if fin else None,
                "revenue_usd": rev_usd,
                "operating_income_usd": op_inc_usd,
                "epr_bps_of_revenue": round(epr_bps, 2) if epr_bps is not None else None,
                "epr_pct_of_op_income": round(epr_pct_op, 2) if epr_pct_op is not None else None,
                "filing_url": fin.get("filing_url") if fin else None,
            }
        )

    rows.sort(key=lambda r: float(r["modeled_epr_fee_usd"]), reverse=True)
    return rows
