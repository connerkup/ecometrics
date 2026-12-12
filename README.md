# 🌱 EcoMetrics - Packaging ESG, Financial Intelligence & EPR Simulator

[![CI](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml/badge.svg)](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml)

Integrated business intelligence platform combining dbt, DuckDB, and Streamlit to analyze packaging operations, unit economics, and statutory US Extended Producer Responsibility (EPR) exposure.

**Quickstart:** [QUICKSTART.md](./QUICKSTART.md) | **Streamlit entry:** `ecometrics/Home.py` | **Live demo:** [https://ecometrics.streamlit.app](https://ecometrics.streamlit.app)

## Data & Model Scope

- **Operations dataset:** `PackagingCo` in `ecometrics/portfolio.duckdb` is a synthetic multi-plant packaging dataset modeled through dbt staging, fact, and mart tables (`73,000` synthetic sales rows and `36,500` production batch rows across 5 product lines).
- **Statutory EPR & landed-TCO engine:** `src/packagingco_insights/analysis/epr_economics.py` pairs the synthetic operations data with public CAA Oregon 2026, CAA Colorado 2026, and modeled California SB 54 reference fee schedules (all rates user-editable inside the simulator) plus illustrative packaging swap archetypes. Zero proprietary or confidential company pricing data is included.

## Core Modules & Dashboard Pages

| Component | Path | What It Does |
|---|---|---|
| Executive Dashboard | `ecometrics/Home.py` | Cross-functional financial, ESG, and supply chain KPIs |
| ESG Insights | `ecometrics/pages/1_ESG_Insights.py` | Emissions, water recycling, waste, and PCR material trends |
| Financial Analysis | `ecometrics/pages/2_Financial_Analysis.py` | Margin, revenue efficiency, and regional mix breakdown |
| Supply Chain Insights | `ecometrics/pages/3_Supply_Chain_Insights.py` | Supplier on-time delivery, defect rate, and variance metrics |
| Customer Insights | `ecometrics/pages/4_Customer_Insights.py` | Segment mix, transaction value tiers, and profitability |
| Data Browser | `ecometrics/pages/5_Data_Browser.py` | Interactive DuckDB schema, row count, and null inspection |
| Forecasting | `ecometrics/pages/6_Forecasting.py` | Revenue, demand, ESG, and customer time-series projections |
| **EPR & Landed-TCO Simulator** | `ecometrics/pages/7_EPR_and_TCO_Simulator.py` | Portfolio EPR liability, Logistics Radius crossover, 2D BOM x distance heatmap, EBITDA bridge & CSV/JSON export |
| EPR Economics Library | `src/packagingco_insights/analysis/epr_economics.py` | Pure-Python EPR fee schedules, eco-modulation, closed-form break-even freight radius, and migration model |

## Architecture

| Directory | Role |
|---|---|
| `dbt/` | dbt models (`finance`, `sustainability`, `supply_chain`), seeds, macros, and SQL integrity tests targeting DuckDB |
| `src/packagingco_insights/` | Installable Python analytics package (`ESGAnalyzer`, `FinanceAnalyzer`, `SupplyChainAnalyzer`, `SalesForecaster`, `epr_economics`) |
| `ecometrics/` | Streamlit Cloud deployable app (`Home.py`, `pages/`, `data_connector.py`, `color_config.py`, `portfolio.duckdb`) |
| `tests/` | Automated `pytest` unit and DuckDB integration suite |
| `notebooks/` & `docs/` | Exploratory notebooks, data architecture, testing, and deployment docs |
| `.github/workflows/ci.yml` | Automated Python 3.11 / 3.12 test and Streamlit compile gate |

## Quick Start

1. Clone and install:

   ```bash
   git clone https://github.com/connerkup/ecometrics.git
   cd ecometrics
   pip install -e .
   ```

2. Run the test suite:

   ```bash
   pytest -v
   ```

3. Launch the Streamlit app:

   ```bash
   cd ecometrics
   streamlit run Home.py
   ```

## License

MIT
