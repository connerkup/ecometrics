"""Statutory US EPR exposure, landed Total Cost of Ownership (TCO), and swap modeling.

All built-in schedules and packaging archetypes represent public statutory fee
structures or illustrative engineering/economic presets (zero proprietary or
confidential company pricing data).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Dict, Iterable, Mapping, Optional, Sequence

import numpy as np
import pandas as pd

KG_TO_LB = 2.20462262185

PLASTIC_EPR_CATEGORIES = frozenset(
    {
        "Plastic Containers",
        "Clear PET (#1) Rigid",
        "Flexible PE Film",
        "EPS Foam / Non-Recyclable Laminate",
        "Biodegradable Packaging",
        "Polycoated Paperboard (Plastic-Lined)",
    }
)


@dataclass(frozen=True)
class EPRJurisdictionSchedule:
    """Statutory or illustrative Extended Producer Responsibility (EPR) rate card."""

    key: str
    label: str
    source_note: str
    effective_year: int
    base_rates_per_lb: Dict[str, float]
    pcr_bonus_max: float = 0.15
    low_recyclability_malus: float = 0.10
    fixed_plastic_surcharge_per_lb: float = 0.0
    component_fee_usd_per_unit: float = 0.0


def _build_multi_state_rates(
    ca: Mapping[str, float],
    co: Mapping[str, float],
    oregon: Mapping[str, float],
) -> Dict[str, float]:
    categories = sorted(set(ca) | set(co) | set(oregon))
    return {
        cat: round(0.7940 * ca[cat] + 0.1200 * co[cat] + 0.0860 * oregon[cat], 4)
        for cat in categories
    }


_CALIFORNIA_2027_RATES: Dict[str, float] = {
    "Aluminum Cans": 0.01,
    "Paper Packaging": 0.025,
    "Biodegradable Packaging": 0.37,
    "Glass Bottles": 0.02,
    "Plastic Containers": 0.43,
    "Clear PET (#1) Rigid": 0.41,
    "Flexible PE Film": 0.54,
    "EPS Foam / Non-Recyclable Laminate": 0.44,
    "Polycoated Paperboard (Plastic-Lined)": 0.36,
}

_COLORADO_2027_RATES: Dict[str, float] = {
    "Aluminum Cans": 0.05,
    "Paper Packaging": 0.10,
    "Biodegradable Packaging": 0.27,
    "Glass Bottles": 0.05,
    "Plastic Containers": 0.21,
    "Clear PET (#1) Rigid": 0.18,
    "Flexible PE Film": 0.62,
    "EPS Foam / Non-Recyclable Laminate": 2.09,
    "Polycoated Paperboard (Plastic-Lined)": 0.25,
}

_OREGON_2027_FINAL_RATES: Dict[str, float] = {
    "Aluminum Cans": -0.09,
    "Paper Packaging": 0.02,
    "Biodegradable Packaging": 0.44,
    "Glass Bottles": 0.00,
    "Plastic Containers": 0.21,
    "Clear PET (#1) Rigid": 0.19,
    "Flexible PE Film": 0.12,
    "EPS Foam / Non-Recyclable Laminate": 0.74,
    "Polycoated Paperboard (Plastic-Lined)": 0.34,
}

_OREGON_2027_BASE_RATES: Dict[str, float] = {
    "Aluminum Cans": -0.03,
    "Paper Packaging": 0.07,
    "Biodegradable Packaging": 0.81,
    "Glass Bottles": 0.04,
    "Plastic Containers": 0.32,
    "Clear PET (#1) Rigid": 0.28,
    "Flexible PE Film": 0.29,
    "EPS Foam / Non-Recyclable Laminate": 1.13,
    "Polycoated Paperboard (Plastic-Lined)": 0.47,
}

_WASHINGTON_2027_EARLY_RATES: Dict[str, float] = {
    "Aluminum Cans": 0.009,
    "Paper Packaging": 0.005,
    "Biodegradable Packaging": 0.017,
    "Glass Bottles": 0.002,
    "Plastic Containers": 0.011,
    "Clear PET (#1) Rigid": 0.011,
    "Flexible PE Film": 0.025,
    "EPS Foam / Non-Recyclable Laminate": 0.011,
    "Polycoated Paperboard (Plastic-Lined)": 0.005,
}

PUBLIC_EPR_SCHEDULES: Dict[str, EPRJurisdictionSchedule] = {
    "california_2027": EPRJurisdictionSchedule(
        key="california_2027",
        label="California SB 54 (CAA 2027 Prelim, All-In)",
        source_note=(
            "CAA California Preliminary 2027 schedule (published Oct 1, 2026): base fees plus "
            "mandatory +$0.03/lb Reuse, +$0.26/lb PPMF weight surcharge, and $0.001/component fee on plastics."
        ),
        effective_year=2027,
        base_rates_per_lb=_CALIFORNIA_2027_RATES,
        fixed_plastic_surcharge_per_lb=0.29,
        component_fee_usd_per_unit=0.001,
    ),
    "colorado_2027": EPRJurisdictionSchedule(
        key="colorado_2027",
        label="Colorado HB 22-1355 (CAA 2027 Final)",
        source_note=(
            "CAA Colorado Final 2027 Producer Dues schedule (published Oct 1, 2026); passive "
            "detriments and High Recycling Rate modifiers are already built into published dues."
        ),
        effective_year=2027,
        base_rates_per_lb=_COLORADO_2027_RATES,
        pcr_bonus_max=0.0,
        low_recyclability_malus=0.0,
    ),
    "oregon_2027": EPRJurisdictionSchedule(
        key="oregon_2027",
        label="Oregon SB 582 (CAA 2027 Final Net of Reserves)",
        source_note=(
            "CAA Oregon Final 2027 Producer Fees (published Oct 1, 2026) after ~$80M program "
            "reserve drawdown, producing negative net credits on Aluminum (-$0.09/lb)."
        ),
        effective_year=2027,
        base_rates_per_lb=_OREGON_2027_FINAL_RATES,
    ),
    "oregon_2027_base": EPRJurisdictionSchedule(
        key="oregon_2027_base",
        label="Oregon SB 582 (CAA 2027 Base Pre-Reserve)",
        source_note=(
            "CAA Oregon 2027 underlying base fee rates before one-time ~$80M reserve credits."
        ),
        effective_year=2027,
        base_rates_per_lb=_OREGON_2027_BASE_RATES,
    ),
    "washington_2027_early": EPRJurisdictionSchedule(
        key="washington_2027_early",
        label="Washington SB 5284 (CAA 2027 Early Fees)",
        source_note=(
            "CAA Washington 2027 Early Fees covering program buildout and regulatory costs "
            "(flat startup dues; full material management fees launch in 2030)."
        ),
        effective_year=2027,
        base_rates_per_lb=_WASHINGTON_2027_EARLY_RATES,
        pcr_bonus_max=0.0,
        low_recyclability_malus=0.0,
    ),
    "multi_state_us_mix": EPRJurisdictionSchedule(
        key="multi_state_us_mix",
        label="US Active EPR Mix (Census-Weighted CA/CO/OR Base)",
        source_note=(
            "2024 US Census population-weighted steady-state mix: 79.4% California (39.43M), "
            "12.0% Colorado (5.96M), and 8.6% Oregon Base pre-reserve (4.27M)."
        ),
        effective_year=2027,
        base_rates_per_lb=_build_multi_state_rates(
            _CALIFORNIA_2027_RATES,
            _COLORADO_2027_RATES,
            _OREGON_2027_BASE_RATES,
        ),
        pcr_bonus_max=0.12,
        low_recyclability_malus=0.08,
        fixed_plastic_surcharge_per_lb=0.2303,
        component_fee_usd_per_unit=0.0008,
    ),
}


@dataclass(frozen=True)
class PackagingFormatSpec:
    """Physical, unit-cost, logistics, and sustainability specification for a format."""

    name: str
    material_category: str
    unit_bom_usd: float
    unit_weight_kg: float
    units_per_pallet: int
    pallets_per_truckload: int = 26
    recycled_content_pct: float = 0.0
    recycling_rate_pct: float = 50.0
    co2e_kg_per_unit: float = 0.5
    storage_months: float = 1.0
    monthly_pallet_storage_usd: float = 22.0

    def __post_init__(self) -> None:
        if self.units_per_pallet <= 0:
            raise ValueError("units_per_pallet must be positive")
        if self.pallets_per_truckload <= 0:
            raise ValueError("pallets_per_truckload must be positive")
        if self.unit_weight_kg < 0:
            raise ValueError("unit_weight_kg cannot be negative")
        if self.unit_bom_usd < 0:
            raise ValueError("unit_bom_usd cannot be negative")
        if self.storage_months < 0:
            raise ValueError("storage_months cannot be negative")
        if self.monthly_pallet_storage_usd < 0:
            raise ValueError("monthly_pallet_storage_usd cannot be negative")
        if not 0.0 <= self.recycled_content_pct <= 100.0:
            raise ValueError("recycled_content_pct must be between 0 and 100")
        if not 0.0 <= self.recycling_rate_pct <= 100.0:
            raise ValueError("recycling_rate_pct must be between 0 and 100")


PACKAGING_ARCHETYPES: Dict[str, PackagingFormatSpec] = {
    "rigid_foam_shipper": PackagingFormatSpec(
        name="Rigid EPS Foam Shipper (Incumbent)",
        material_category="EPS Foam / Non-Recyclable Laminate",
        unit_bom_usd=2.40,
        unit_weight_kg=0.38,
        units_per_pallet=48,
        pallets_per_truckload=26,
        recycled_content_pct=0.0,
        recycling_rate_pct=5.0,
        co2e_kg_per_unit=1.95,
    ),
    "nestable_fiber_shipper": PackagingFormatSpec(
        name="Nestable Molded Fiber Shipper (Alternative)",
        material_category="Paper Packaging",
        unit_bom_usd=2.85,
        unit_weight_kg=0.55,
        units_per_pallet=216,
        pallets_per_truckload=26,
        recycled_content_pct=85.0,
        recycling_rate_pct=88.0,
        co2e_kg_per_unit=0.62,
    ),
    "virgin_pp_container": PackagingFormatSpec(
        name="Rigid PP #5 Food Container (Incumbent)",
        material_category="Plastic Containers",
        unit_bom_usd=0.42,
        unit_weight_kg=0.045,
        units_per_pallet=1800,
        pallets_per_truckload=26,
        recycled_content_pct=10.0,
        recycling_rate_pct=35.0,
        co2e_kg_per_unit=0.14,
    ),
    "pcr_paperboard_container": PackagingFormatSpec(
        name="Uncoated High-PCR Molded Fiber Tub (Alternative)",
        material_category="Paper Packaging",
        unit_bom_usd=0.46,
        unit_weight_kg=0.042,
        units_per_pallet=2400,
        pallets_per_truckload=26,
        recycled_content_pct=75.0,
        recycling_rate_pct=86.0,
        co2e_kg_per_unit=0.065,
    ),
    "glass_bottle_standard": PackagingFormatSpec(
        name="Standard Flint Glass Bottle",
        material_category="Glass Bottles",
        unit_bom_usd=0.34,
        unit_weight_kg=0.28,
        units_per_pallet=1200,
        pallets_per_truckload=26,
        recycled_content_pct=25.0,
        recycling_rate_pct=72.0,
        co2e_kg_per_unit=0.26,
    ),
    "aluminum_can_standard": PackagingFormatSpec(
        name="12 oz Beverage Aluminum Can",
        material_category="Aluminum Cans",
        unit_bom_usd=0.21,
        unit_weight_kg=0.015,
        units_per_pallet=6400,
        pallets_per_truckload=26,
        recycled_content_pct=68.0,
        recycling_rate_pct=90.0,
        co2e_kg_per_unit=0.11,
    ),
}


def get_schedule(jurisdiction: str) -> EPRJurisdictionSchedule:
    """Resolve an EPR jurisdiction schedule by key."""
    if jurisdiction not in PUBLIC_EPR_SCHEDULES:
        valid = ", ".join(sorted(PUBLIC_EPR_SCHEDULES))
        raise ValueError(f"Unknown jurisdiction '{jurisdiction}'. Valid options: {valid}")
    return PUBLIC_EPR_SCHEDULES[jurisdiction]


def compute_eco_modulation_factor(
    recycled_content_pct: float,
    recycling_rate_pct: float,
    pcr_bonus_max: float = 0.15,
    low_recyclability_malus: float = 0.10,
) -> float:
    """Compute multiplicative eco-modulation factor on statutory base EPR dues.

    - Linear PCR credit from ``0.0`` at ``<= 30%`` to ``pcr_bonus_max`` at ``>= 80%``.
    - Low-recyclability malus ``+low_recyclability_malus`` when recycling rate ``< 50%``.
    - Factor clamped to ``[0.75, 1.25]``.
    """
    pcr = float(np.clip(recycled_content_pct, 0.0, 100.0))
    rr = float(np.clip(recycling_rate_pct, 0.0, 100.0))

    pcr_progress = float(np.clip((pcr - 30.0) / 50.0, 0.0, 1.0))
    bonus = pcr_bonus_max * pcr_progress
    malus = low_recyclability_malus if rr < 50.0 else 0.0

    factor = 1.0 - bonus + malus
    return float(np.clip(factor, 0.75, 1.25))


def _resolve_effective_rate(
    base_rate: float,
    category: str,
    pcr_pct: float,
    rr_pct: float,
    schedule: EPRJurisdictionSchedule,
    apply_eco_modulation: bool,
    custom_override: bool = False,
) -> tuple[float, float]:
    """Compute effective fee per lb and realized factor, isolating statutory flat surcharges."""
    if (
        not apply_eco_modulation
        or base_rate <= 0.0
        or (schedule.pcr_bonus_max == 0.0 and schedule.low_recyclability_malus == 0.0)
    ):
        return 1.0, float(base_rate)

    raw_factor = compute_eco_modulation_factor(
        pcr_pct,
        rr_pct,
        pcr_bonus_max=schedule.pcr_bonus_max,
        low_recyclability_malus=schedule.low_recyclability_malus,
    )
    if (
        not custom_override
        and schedule.fixed_plastic_surcharge_per_lb > 0.0
        and category in PLASTIC_EPR_CATEGORIES
    ):
        non_mod = min(float(base_rate), schedule.fixed_plastic_surcharge_per_lb)
        eff = non_mod + max(0.0, float(base_rate) - non_mod) * raw_factor
        return eff / float(base_rate), eff
    return raw_factor, float(base_rate) * raw_factor


def _resolve_col(df: pd.DataFrame, candidates: Sequence[str], default: Optional[float] = None) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    if default is not None:
        return pd.Series(default, index=df.index, dtype=float)
    raise ValueError(f"Missing any expected column from {list(candidates)}")


def _aggregate_esg_by_product_line(esg_df: Optional[pd.DataFrame]) -> pd.DataFrame:
    if esg_df is None or esg_df.empty:
        return pd.DataFrame(
            columns=[
                "product_line",
                "avg_recycled_material_pct",
                "avg_recycling_rate_pct",
                "total_emissions_kg_co2",
            ]
        )

    work = pd.DataFrame({"product_line": esg_df["product_line"]})
    work["avg_recycled_material_pct"] = _resolve_col(
        esg_df, ["avg_recycled_material_pct", "recycled_material_pct"], default=0.0
    )
    work["avg_recycling_rate_pct"] = _resolve_col(
        esg_df, ["avg_recycling_rate_pct", "recycling_rate_pct"], default=75.0
    )
    work["total_emissions_kg_co2"] = _resolve_col(
        esg_df, ["total_emissions_kg_co2", "emissions_kg_co2"], default=0.0
    )
    return (
        work.groupby("product_line", as_index=False)
        .agg(
            avg_recycled_material_pct=("avg_recycled_material_pct", "mean"),
            avg_recycling_rate_pct=("avg_recycling_rate_pct", "mean"),
            total_emissions_kg_co2=("total_emissions_kg_co2", "sum"),
        )
    )


def calculate_portfolio_epr_exposure(
    finance_df: pd.DataFrame,
    esg_df: Optional[pd.DataFrame] = None,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    custom_rates_per_lb: Optional[Mapping[str, float]] = None,
    covered_share: float = 1.0,
) -> pd.DataFrame:
    """Aggregate packaging weight, revenue, profit, and statutory EPR liability by product line."""
    if not isinstance(finance_df, pd.DataFrame) or finance_df.empty:
        raise ValueError("finance_df must be a non-empty pandas DataFrame")
    if "product_line" not in finance_df.columns:
        raise ValueError("finance_df must contain 'product_line'")
    if not 0.0 <= covered_share <= 1.0:
        raise ValueError("covered_share must be between 0.0 and 1.0")

    schedule = get_schedule(jurisdiction)
    effective_rates = dict(schedule.base_rates_per_lb)
    if custom_rates_per_lb:
        for k, v in custom_rates_per_lb.items():
            effective_rates[k] = float(v)

    fin = pd.DataFrame({"product_line": finance_df["product_line"]})
    fin["total_weight_kg"] = _resolve_col(finance_df, ["total_weight_kg", "weight_kg"])
    fin["total_revenue"] = _resolve_col(finance_df, ["total_revenue", "revenue"])
    fin["total_profit_margin"] = _resolve_col(
        finance_df, ["total_profit_margin", "profit_margin"]
    )

    agg = fin.groupby("product_line", as_index=False).sum(numeric_only=True)
    esg_agg = _aggregate_esg_by_product_line(esg_df)
    if not esg_agg.empty:
        agg = agg.merge(esg_agg, on="product_line", how="left")
    else:
        agg["avg_recycled_material_pct"] = 0.0
        agg["avg_recycling_rate_pct"] = 75.0
        agg["total_emissions_kg_co2"] = 0.0

    agg["avg_recycled_material_pct"] = agg["avg_recycled_material_pct"].fillna(0.0)
    agg["avg_recycling_rate_pct"] = agg["avg_recycling_rate_pct"].fillna(75.0)
    agg["total_emissions_kg_co2"] = agg["total_emissions_kg_co2"].fillna(0.0)

    agg["total_weight_lb"] = agg["total_weight_kg"] * KG_TO_LB
    agg["covered_weight_lb"] = agg["total_weight_lb"] * covered_share

    default_rate = float(np.mean(list(effective_rates.values()))) if effective_rates else 0.25
    agg["base_rate_per_lb"] = agg["product_line"].map(effective_rates).fillna(default_rate)

    custom_keys = set(custom_rates_per_lb.keys()) if custom_rates_per_lb else set()
    factors: List[float] = []
    eff_rates: List[float] = []
    for pl, base_r, pcr, rr in zip(
        agg["product_line"],
        agg["base_rate_per_lb"],
        agg["avg_recycled_material_pct"],
        agg["avg_recycling_rate_pct"],
    ):
        f_val, e_val = _resolve_effective_rate(
            float(base_r),
            str(pl),
            float(pcr),
            float(rr),
            schedule,
            apply_eco_modulation=apply_eco_modulation,
            custom_override=(str(pl) in custom_keys),
        )
        factors.append(f_val)
        eff_rates.append(e_val)
    agg["eco_mod_factor"] = factors
    agg["effective_rate_per_lb"] = eff_rates
    agg["gross_epr_fee_usd"] = agg["covered_weight_lb"] * agg["base_rate_per_lb"]
    agg["net_epr_fee_usd"] = agg["covered_weight_lb"] * agg["effective_rate_per_lb"]
    agg["eco_mod_savings_usd"] = agg["gross_epr_fee_usd"] - agg["net_epr_fee_usd"]
    agg["post_epr_profit_usd"] = agg["total_profit_margin"] - agg["net_epr_fee_usd"]

    rev = agg["total_revenue"].to_numpy(dtype=float)
    pre_profit = agg["total_profit_margin"].to_numpy(dtype=float)
    post_profit = agg["post_epr_profit_usd"].to_numpy(dtype=float)
    net_fee = agg["net_epr_fee_usd"].to_numpy(dtype=float)

    agg["pre_epr_margin_pct"] = np.divide(
        pre_profit * 100.0, rev, out=np.zeros_like(rev), where=rev > 0.0
    )
    agg["post_epr_margin_pct"] = np.divide(
        post_profit * 100.0, rev, out=np.zeros_like(rev), where=rev > 0.0
    )
    agg["epr_pct_of_revenue"] = np.divide(
        net_fee * 100.0, rev, out=np.zeros_like(rev), where=rev > 0.0
    )
    agg["margin_compression_bps"] = (
        agg["pre_epr_margin_pct"] - agg["post_epr_margin_pct"]
    ) * 100.0

    return agg.sort_values("net_epr_fee_usd", ascending=False).reset_index(drop=True)


def evaluate_format_tco(
    spec: PackagingFormatSpec,
    freight_distance_miles: float,
    freight_rate_per_mile_usd: float = 3.25,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    custom_rate_per_lb: Optional[float] = None,
    carbon_price_per_tonne_usd: float = 0.0,
    schedule_override: Optional[EPRJurisdictionSchedule] = None,
) -> Dict[str, float]:
    """Compute landed Total Cost of Ownership (TCO) breakdown per 1,000 units."""
    if freight_distance_miles < 0:
        raise ValueError("freight_distance_miles cannot be negative")
    if freight_rate_per_mile_usd < 0:
        raise ValueError("freight_rate_per_mile_usd cannot be negative")
    if carbon_price_per_tonne_usd < 0:
        raise ValueError("carbon_price_per_tonne_usd cannot be negative")

    schedule = schedule_override if schedule_override is not None else get_schedule(jurisdiction)
    custom_override = custom_rate_per_lb is not None
    base_rate = (
        float(custom_rate_per_lb)
        if custom_rate_per_lb is not None
        else schedule.base_rates_per_lb.get(spec.material_category, 0.25)
    )
    eco_factor, effective_rate = _resolve_effective_rate(
        base_rate,
        spec.material_category,
        spec.recycled_content_pct,
        spec.recycling_rate_pct,
        schedule,
        apply_eco_modulation=apply_eco_modulation,
        custom_override=custom_override,
    )

    units_per_truck = float(spec.units_per_pallet * spec.pallets_per_truckload)
    bom_per_1k = spec.unit_bom_usd * 1000.0
    freight_per_1k = (
        (freight_distance_miles * freight_rate_per_mile_usd) / units_per_truck
    ) * 1000.0
    warehouse_per_1k = (
        (spec.storage_months * spec.monthly_pallet_storage_usd) / spec.units_per_pallet
    ) * 1000.0
    component_fee_per_1k = (
        schedule.component_fee_usd_per_unit * 1000.0
        if (not custom_override and spec.material_category in PLASTIC_EPR_CATEGORIES)
        else 0.0
    )
    epr_per_1k = spec.unit_weight_kg * KG_TO_LB * effective_rate * 1000.0 + component_fee_per_1k
    co2e_kg_per_1k = spec.co2e_kg_per_unit * 1000.0
    carbon_per_1k = (co2e_kg_per_1k / 1000.0) * carbon_price_per_tonne_usd
    landed_tco_per_1k = (
        bom_per_1k + freight_per_1k + warehouse_per_1k + epr_per_1k + carbon_per_1k
    )

    return {
        "bom_per_1k": float(bom_per_1k),
        "freight_per_1k": float(freight_per_1k),
        "warehouse_per_1k": float(warehouse_per_1k),
        "epr_per_1k": float(epr_per_1k),
        "carbon_per_1k": float(carbon_per_1k),
        "landed_tco_per_1k": float(landed_tco_per_1k),
        "units_per_truck": units_per_truck,
        "effective_epr_rate_per_lb": float(effective_rate),
        "co2e_kg_per_1k": float(co2e_kg_per_1k),
    }


def compute_breakeven_freight_radius(
    incumbent: PackagingFormatSpec,
    alternative: PackagingFormatSpec,
    freight_rate_per_mile_usd: float = 3.25,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    carbon_price_per_tonne_usd: float = 0.0,
    schedule_override: Optional[EPRJurisdictionSchedule] = None,
) -> Dict[str, Any]:
    """Compute exact analytical break-even freight distance (miles) for a swap."""
    inc0 = evaluate_format_tco(
        incumbent,
        freight_distance_miles=0.0,
        freight_rate_per_mile_usd=freight_rate_per_mile_usd,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        schedule_override=schedule_override,
    )
    alt0 = evaluate_format_tco(
        alternative,
        freight_distance_miles=0.0,
        freight_rate_per_mile_usd=freight_rate_per_mile_usd,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        schedule_override=schedule_override,
    )

    # Positive means alternative costs more at origin (distance = 0)
    non_freight_delta_per_1k = alt0["landed_tco_per_1k"] - inc0["landed_tco_per_1k"]

    inc_freight_slope = (
        freight_rate_per_mile_usd / inc0["units_per_truck"]
    ) * 1000.0
    alt_freight_slope = (
        freight_rate_per_mile_usd / alt0["units_per_truck"]
    ) * 1000.0
    freight_savings_per_mile_per_1k = inc_freight_slope - alt_freight_slope

    tol = 1e-9
    if abs(freight_savings_per_mile_per_1k) <= tol:
        status = (
            "equivalent"
            if abs(non_freight_delta_per_1k) <= 1e-6
            else (
                "cheaper_at_origin"
                if non_freight_delta_per_1k < 0
                else "no_freight_breakeven"
            )
        )
        return {
            "breakeven_miles": None,
            "status": status,
            "non_freight_delta_per_1k": float(non_freight_delta_per_1k),
            "freight_savings_per_mile_per_1k": float(freight_savings_per_mile_per_1k),
        }

    if non_freight_delta_per_1k <= 0.0 and freight_savings_per_mile_per_1k > 0.0:
        return {
            "breakeven_miles": 0.0,
            "status": "cheaper_at_origin",
            "non_freight_delta_per_1k": float(non_freight_delta_per_1k),
            "freight_savings_per_mile_per_1k": float(freight_savings_per_mile_per_1k),
        }

    if non_freight_delta_per_1k > 0.0 and freight_savings_per_mile_per_1k > 0.0:
        miles = non_freight_delta_per_1k / freight_savings_per_mile_per_1k
        return {
            "breakeven_miles": float(miles),
            "status": "breakeven_exists",
            "non_freight_delta_per_1k": float(non_freight_delta_per_1k),
            "freight_savings_per_mile_per_1k": float(freight_savings_per_mile_per_1k),
        }

    if non_freight_delta_per_1k < 0.0 and freight_savings_per_mile_per_1k < 0.0:
        # Alternative is cheaper at origin, loses advantage past max radius
        miles = non_freight_delta_per_1k / freight_savings_per_mile_per_1k
        return {
            "breakeven_miles": float(miles),
            "status": "breakeven_exists",
            "non_freight_delta_per_1k": float(non_freight_delta_per_1k),
            "freight_savings_per_mile_per_1k": float(freight_savings_per_mile_per_1k),
        }

    return {
        "breakeven_miles": None,
        "status": "no_freight_breakeven",
        "non_freight_delta_per_1k": float(non_freight_delta_per_1k),
        "freight_savings_per_mile_per_1k": float(freight_savings_per_mile_per_1k),
    }


def compare_packaging_swap(
    incumbent: PackagingFormatSpec,
    alternative: PackagingFormatSpec,
    freight_distance_miles: float = 500.0,
    freight_rate_per_mile_usd: float = 3.25,
    annual_units: int = 1_000_000,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    carbon_price_per_tonne_usd: float = 0.0,
    schedule_override: Optional[EPRJurisdictionSchedule] = None,
) -> Dict[str, Any]:
    """Compare incumbent vs alternative packaging formats at a target haul distance."""
    if annual_units < 0:
        raise ValueError("annual_units cannot be negative")

    inc = evaluate_format_tco(
        incumbent,
        freight_distance_miles=freight_distance_miles,
        freight_rate_per_mile_usd=freight_rate_per_mile_usd,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        schedule_override=schedule_override,
    )
    alt = evaluate_format_tco(
        alternative,
        freight_distance_miles=freight_distance_miles,
        freight_rate_per_mile_usd=freight_rate_per_mile_usd,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        schedule_override=schedule_override,
    )
    breakeven = compute_breakeven_freight_radius(
        incumbent,
        alternative,
        freight_rate_per_mile_usd=freight_rate_per_mile_usd,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        schedule_override=schedule_override,
    )

    net_savings_per_1k = inc["landed_tco_per_1k"] - alt["landed_tco_per_1k"]
    annual_ebitda_impact_usd = net_savings_per_1k * (annual_units / 1000.0)
    co2e_reduction_kg_per_1k = inc["co2e_kg_per_1k"] - alt["co2e_kg_per_1k"]
    annual_co2e_reduction_kg = co2e_reduction_kg_per_1k * (annual_units / 1000.0)
    co2e_reduction_pct = (
        (co2e_reduction_kg_per_1k / inc["co2e_kg_per_1k"]) * 100.0
        if inc["co2e_kg_per_1k"] > 0.0
        else 0.0
    )

    return {
        "incumbent": inc,
        "alternative": alt,
        "net_savings_per_1k": float(net_savings_per_1k),
        "annual_ebitda_impact_usd": float(annual_ebitda_impact_usd),
        "co2e_reduction_kg_per_1k": float(co2e_reduction_kg_per_1k),
        "annual_co2e_reduction_kg": float(annual_co2e_reduction_kg),
        "co2e_reduction_pct": float(co2e_reduction_pct),
        "breakeven": breakeven,
    }


def build_distance_sensitivity_curve(
    incumbent: PackagingFormatSpec,
    alternative: PackagingFormatSpec,
    distances_miles: Iterable[float],
    freight_rate_per_mile_usd: float = 3.25,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    carbon_price_per_tonne_usd: float = 0.0,
) -> pd.DataFrame:
    """Evaluate landed TCO per 1,000 units across haul distances."""
    rows = []
    for miles in distances_miles:
        dist = float(miles)
        inc = evaluate_format_tco(
            incumbent,
            freight_distance_miles=dist,
            freight_rate_per_mile_usd=freight_rate_per_mile_usd,
            jurisdiction=jurisdiction,
            apply_eco_modulation=apply_eco_modulation,
            carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        )
        alt = evaluate_format_tco(
            alternative,
            freight_distance_miles=dist,
            freight_rate_per_mile_usd=freight_rate_per_mile_usd,
            jurisdiction=jurisdiction,
            apply_eco_modulation=apply_eco_modulation,
            carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
        )
        rows.append(
            {
                "distance_miles": dist,
                "incumbent_tco_per_1k": inc["landed_tco_per_1k"],
                "alternative_tco_per_1k": alt["landed_tco_per_1k"],
                "net_savings_per_1k": inc["landed_tco_per_1k"] - alt["landed_tco_per_1k"],
            }
        )
    return pd.DataFrame(rows)


def build_2d_tco_sensitivity_grid(
    incumbent: PackagingFormatSpec,
    alternative: PackagingFormatSpec,
    distances_miles: Sequence[float],
    bom_deltas_usd: Sequence[float],
    freight_rate_per_mile_usd: float = 3.25,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    carbon_price_per_tonne_usd: float = 0.0,
) -> pd.DataFrame:
    """Build matrix of net savings per 1k units across BOM deltas (rows) and miles (cols)."""
    grid: Dict[float, list[float]] = {float(d): [] for d in distances_miles}
    index_labels = []
    for delta in bom_deltas_usd:
        index_labels.append(round(float(delta), 4))
        adjusted_bom = max(0.0, alternative.unit_bom_usd + float(delta))
        alt_mod = replace(alternative, unit_bom_usd=adjusted_bom)
        for dist in distances_miles:
            inc = evaluate_format_tco(
                incumbent,
                freight_distance_miles=float(dist),
                freight_rate_per_mile_usd=freight_rate_per_mile_usd,
                jurisdiction=jurisdiction,
                apply_eco_modulation=apply_eco_modulation,
                carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
            )
            alt = evaluate_format_tco(
                alt_mod,
                freight_distance_miles=float(dist),
                freight_rate_per_mile_usd=freight_rate_per_mile_usd,
                jurisdiction=jurisdiction,
                apply_eco_modulation=apply_eco_modulation,
                carbon_price_per_tonne_usd=carbon_price_per_tonne_usd,
            )
            grid[float(dist)].append(
                round(inc["landed_tco_per_1k"] - alt["landed_tco_per_1k"], 2)
            )
    df = pd.DataFrame(grid, index=index_labels)
    df.index.name = "alt_bom_delta_usd"
    return df


def simulate_material_migration(
    finance_df: pd.DataFrame,
    esg_df: Optional[pd.DataFrame] = None,
    source_product_line: str = "Plastic Containers",
    target_product_line: str = "Paper Packaging",
    migration_pct: float = 50.0,
    bom_cost_delta_pct: float = 6.0,
    weight_ratio: float = 1.05,
    freight_cube_savings_pct_of_opex: float = 4.0,
    emissions_reduction_pct: float = 40.0,
    jurisdiction: str = "california_2027",
    apply_eco_modulation: bool = True,
    covered_share: float = 1.0,
) -> Dict[str, Any]:
    """Simulate migrating revenue share from a higher-EPR format into a lower-EPR format."""
    if not isinstance(finance_df, pd.DataFrame) or finance_df.empty:
        raise ValueError("finance_df must be a non-empty pandas DataFrame")
    if not 0.0 <= migration_pct <= 100.0:
        raise ValueError("migration_pct must be between 0 and 100")
    if weight_ratio < 0.0:
        raise ValueError("weight_ratio cannot be negative")

    base_epr = calculate_portfolio_epr_exposure(
        finance_df=finance_df,
        esg_df=esg_df,
        jurisdiction=jurisdiction,
        apply_eco_modulation=apply_eco_modulation,
        covered_share=covered_share,
    )

    fin_costs = pd.DataFrame({"product_line": finance_df["product_line"]})
    fin_costs["total_cost_of_goods"] = _resolve_col(
        finance_df, ["total_cost_of_goods", "cost_of_goods"], default=0.0
    )
    fin_costs["total_operating_cost"] = _resolve_col(
        finance_df, ["total_operating_cost", "operating_cost"], default=0.0
    )
    cost_agg = fin_costs.groupby("product_line", as_index=False).sum(numeric_only=True)

    by_line = base_epr.merge(cost_agg, on="product_line", how="left")
    by_line["post_migration_epr_fee_usd"] = by_line["net_epr_fee_usd"]
    by_line["post_migration_cogs_usd"] = by_line["total_cost_of_goods"]
    by_line["post_migration_opex_usd"] = by_line["total_operating_cost"]
    by_line["post_migration_emissions_kg_co2"] = by_line["total_emissions_kg_co2"]
    by_line["post_migration_profit_usd"] = by_line["post_epr_profit_usd"]

    m = migration_pct / 100.0
    src_mask = by_line["product_line"] == source_product_line
    tgt_mask = by_line["product_line"] == target_product_line

    if src_mask.any() and m > 0.0:
        src_row = by_line.loc[src_mask].iloc[0]
        target_rate = (
            float(by_line.loc[tgt_mask, "effective_rate_per_lb"].iloc[0])
            if tgt_mask.any()
            else get_schedule(jurisdiction).base_rates_per_lb.get(target_product_line, 0.06)
        )

        migrated_cogs_base = float(src_row["total_cost_of_goods"]) * m
        migrated_opex_base = float(src_row["total_operating_cost"]) * m
        migrated_weight_lb = float(src_row["covered_weight_lb"]) * m
        migrated_emissions_base = float(src_row["total_emissions_kg_co2"]) * m

        cogs_delta = migrated_cogs_base * (bom_cost_delta_pct / 100.0)
        opex_delta = -migrated_opex_base * (freight_cube_savings_pct_of_opex / 100.0)
        migrated_target_epr = migrated_weight_lb * weight_ratio * target_rate
        migrated_post_emissions = migrated_emissions_base * (
            1.0 - emissions_reduction_pct / 100.0
        )

        # Reduce source line proportionally so 100% migration zeroes source exposure
        remaining = 1.0 - m
        migrated_rev = float(src_row["total_revenue"]) * m
        src_pre_profit_remaining = float(src_row["total_profit_margin"]) * remaining
        src_epr_remaining = float(src_row["net_epr_fee_usd"]) * remaining
        by_line.loc[src_mask, "total_revenue"] = float(src_row["total_revenue"]) * remaining
        by_line.loc[src_mask, "post_migration_epr_fee_usd"] = src_epr_remaining
        by_line.loc[src_mask, "post_migration_cogs_usd"] = (
            float(src_row["total_cost_of_goods"]) * remaining
        )
        by_line.loc[src_mask, "post_migration_opex_usd"] = (
            float(src_row["total_operating_cost"]) * remaining
        )
        by_line.loc[src_mask, "post_migration_emissions_kg_co2"] = (
            float(src_row["total_emissions_kg_co2"]) * remaining
        )
        by_line.loc[src_mask, "post_migration_profit_usd"] = (
            src_pre_profit_remaining - src_epr_remaining
        )

        # Credit migrated economics onto target product line when present
        migrated_pre_epr_profit = (
            float(src_row["total_profit_margin"]) * m - cogs_delta - opex_delta
        )
        migrated_post_epr_profit = migrated_pre_epr_profit - migrated_target_epr
        if tgt_mask.any():
            by_line.loc[tgt_mask, "total_revenue"] += migrated_rev
            by_line.loc[tgt_mask, "post_migration_epr_fee_usd"] += migrated_target_epr
            by_line.loc[tgt_mask, "post_migration_cogs_usd"] += (
                migrated_cogs_base + cogs_delta
            )
            by_line.loc[tgt_mask, "post_migration_opex_usd"] += (
                migrated_opex_base + opex_delta
            )
            by_line.loc[tgt_mask, "post_migration_emissions_kg_co2"] += (
                migrated_post_emissions
            )
            by_line.loc[tgt_mask, "post_migration_profit_usd"] += migrated_post_epr_profit
        else:
            extra = {
                "product_line": target_product_line,
                "total_weight_kg": 0.0,
                "total_revenue": migrated_rev,
                "total_profit_margin": 0.0,
                "avg_recycled_material_pct": 0.0,
                "avg_recycling_rate_pct": 75.0,
                "total_emissions_kg_co2": 0.0,
                "total_weight_lb": 0.0,
                "covered_weight_lb": 0.0,
                "base_rate_per_lb": target_rate,
                "eco_mod_factor": 1.0,
                "effective_rate_per_lb": target_rate,
                "gross_epr_fee_usd": 0.0,
                "net_epr_fee_usd": 0.0,
                "eco_mod_savings_usd": 0.0,
                "post_epr_profit_usd": 0.0,
                "pre_epr_margin_pct": 0.0,
                "post_epr_margin_pct": 0.0,
                "epr_pct_of_revenue": 0.0,
                "margin_compression_bps": 0.0,
                "total_cost_of_goods": 0.0,
                "total_operating_cost": 0.0,
                "post_migration_epr_fee_usd": migrated_target_epr,
                "post_migration_cogs_usd": migrated_cogs_base + cogs_delta,
                "post_migration_opex_usd": migrated_opex_base + opex_delta,
                "post_migration_emissions_kg_co2": migrated_post_emissions,
                "post_migration_profit_usd": migrated_post_epr_profit,
            }
            by_line = pd.concat([by_line, pd.DataFrame([extra])], ignore_index=True)

    base_rev = float(by_line["total_revenue"].sum())
    base_cogs = float(by_line["total_cost_of_goods"].sum())
    base_opex = float(by_line["total_operating_cost"].sum())
    base_epr_total = float(by_line["net_epr_fee_usd"].sum())
    base_post_profit = float(by_line["post_epr_profit_usd"].sum())
    base_emissions = float(by_line["total_emissions_kg_co2"].sum())

    post_cogs = float(by_line["post_migration_cogs_usd"].sum())
    post_opex = float(by_line["post_migration_opex_usd"].sum())
    post_epr_total = float(by_line["post_migration_epr_fee_usd"].sum())
    post_profit = float(by_line["post_migration_profit_usd"].sum())
    post_emissions = float(by_line["post_migration_emissions_kg_co2"].sum())

    base_margin_pct = (base_post_profit / base_rev * 100.0) if base_rev > 0 else 0.0
    post_margin_pct = (post_profit / base_rev * 100.0) if base_rev > 0 else 0.0

    summary_rows = [
        ("Total Revenue ($)", base_rev, base_rev),
        ("Cost of Goods ($)", base_cogs, post_cogs),
        ("Operating & Freight Cost ($)", base_opex, post_opex),
        ("Statutory EPR Fee ($)", base_epr_total, post_epr_total),
        ("Post-EPR Net Profit ($)", base_post_profit, post_profit),
        ("Post-EPR Net Margin (%)", base_margin_pct, post_margin_pct),
        ("Production Emissions (kg CO2e)", base_emissions, post_emissions),
    ]
    summary_table = pd.DataFrame(
        [
            {
                "Metric": name,
                "Baseline": round(b, 2),
                "Post-Migration": round(p, 2),
                "Delta": round(p - b, 2),
            }
            for name, b, p in summary_rows
        ]
    )

    metrics = {
        "baseline_revenue_usd": base_rev,
        "baseline_epr_fee_usd": base_epr_total,
        "post_migration_epr_fee_usd": post_epr_total,
        "epr_fee_delta_usd": post_epr_total - base_epr_total,
        "cogs_delta_usd": post_cogs - base_cogs,
        "opex_delta_usd": post_opex - base_opex,
        "baseline_post_epr_profit_usd": base_post_profit,
        "post_migration_profit_usd": post_profit,
        "net_ebitda_delta_usd": post_profit - base_post_profit,
        "baseline_post_epr_margin_pct": base_margin_pct,
        "post_migration_margin_pct": post_margin_pct,
        "baseline_emissions_kg_co2": base_emissions,
        "post_migration_emissions_kg_co2": post_emissions,
        "emissions_delta_kg_co2": post_emissions - base_emissions,
    }

    return {
        "summary_table": summary_table,
        "metrics": metrics,
        "by_product_line": by_line,
    }
