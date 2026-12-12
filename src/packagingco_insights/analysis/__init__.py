"""
Analysis modules for packaging company insights.
"""

from .epr_economics import (
    EPRJurisdictionSchedule,
    KG_TO_LB,
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    PackagingFormatSpec,
    build_2d_tco_sensitivity_grid,
    build_distance_sensitivity_curve,
    calculate_portfolio_epr_exposure,
    compare_packaging_swap,
    compute_breakeven_freight_radius,
    compute_eco_modulation_factor,
    evaluate_format_tco,
    get_schedule,
    simulate_material_migration,
)
from .esg_analysis import ESGAnalyzer
from .finance_analysis import FinanceAnalyzer
from .forecasting import SalesForecaster
from .supply_chain_analysis import (
    SupplyChainAnalyzer,
    analyze_supply_chain_data,
    generate_supply_chain_report,
)

__all__ = [
    "ESGAnalyzer",
    "FinanceAnalyzer",
    "SalesForecaster",
    "SupplyChainAnalyzer",
    "analyze_supply_chain_data",
    "generate_supply_chain_report",
    "KG_TO_LB",
    "EPRJurisdictionSchedule",
    "PUBLIC_EPR_SCHEDULES",
    "PackagingFormatSpec",
    "PACKAGING_ARCHETYPES",
    "get_schedule",
    "compute_eco_modulation_factor",
    "calculate_portfolio_epr_exposure",
    "evaluate_format_tco",
    "compare_packaging_swap",
    "compute_breakeven_freight_radius",
    "build_distance_sensitivity_curve",
    "build_2d_tco_sensitivity_grid",
    "simulate_material_migration",
]
