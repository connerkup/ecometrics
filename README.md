# EcoMetrics - Packaging ESG, Financial Intelligence & EPR Simulator

[![CI](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml/badge.svg)](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml)

Integrated business intelligence and statutory Extended Producer Responsibility (EPR) economics platform combining dbt, DuckDB, Python, React, shadcn/ui, and Apache ECharts.

- **Primary Web App (Cloudflare Pages):** [https://ecometrics.connerkupferberg.com](https://ecometrics.connerkupferberg.com)
- **Quickstart:** [QUICKSTART.md](./QUICKSTART.md)
- **Legacy Streamlit Mirror:** `ecometrics/Home.py` ([https://ecometrics.streamlit.app](https://ecometrics.streamlit.app))

## Data & Model Scope

- **Operations dataset:** `PackagingCo` in `ecometrics/portfolio.duckdb` is a synthetic multi-plant packaging warehouse built through dbt staging, fact, and mart models (`73,000` synthetic sales rows and `36,500` production batch rows across 5 product lines) and exported via `scripts/export_web_data.py` into compact static JSON files (`web/public/data/`).
- **Statutory EPR & landed-TCO engine:** `src/packagingco_insights/analysis/epr_economics.py` (parity-tested against `web/src/lib/eprEconomics.ts`) pairs the synthetic operations warehouse with public CAA Oregon 2026, CAA Colorado 2026, and modeled California SB 54 reference fee schedules (all rates editable in-app) plus generic packaging swap archetypes and a browser-local SKU BOM CSV analyzer. Zero proprietary or confidential company pricing data is included.

## Web Views & Modules

| View / Module | Location | What It Does |
|---|---|---|
| Statutory EPR & Landed-TCO Simulator | `web/src/views/EprTcoView.tsx` | Portfolio EPR exposure, editable `$/lb` schedules, Logistics Radius crossover, 2D Distance x BOM heatmap, Migration EBITDA bridge, and browser-local CSV BOM upload |
| Executive Overview | `web/src/views/OverviewView.tsx` | Revenue vs CO2e monthly trajectory, margin vs PCR scatter, and product line scorecard |
| ESG & Material Flow | `web/src/views/EsgView.tsx` | Facility emissions, PCR vs virgin material balances, water recycling, and sustainability scores |
| Financial Performance | `web/src/views/FinanceView.tsx` | Monthly revenue/margin trends, regional revenue distribution, and P&L breakdown |
| Supply Chain & Quality | `web/src/views/SupplyChainView.tsx` | Supplier on-time delivery, defect rates, variance, and ESG ratings |
| Customer Segments | `web/src/views/CustomerView.tsx` | Segment/tier contribution, net margins, and sustainable SKU mix |
| Time-Series Forecasting | `web/src/views/ForecastingView.tsx` | Client-side Holt Exponential Smoothing, OLS Trend + 12m Seasonality, and Moving Average with 90% confidence bands |
| dbt / DuckDB Catalog | `web/src/views/DataBrowserView.tsx` | Schema, column null-rate, and sample-row explorer across all 15 warehouse tables |
| Python Core Library | `src/packagingco_insights/` | Single-source Python analytics, `epr_economics.py`, and JSON exporter `scripts/export_web_data.py` |

## Architecture

| Directory | Role |
|---|---|
| `web/` | 100% client-side Vite + React + TypeScript + Tailwind v4 + shadcn/ui + Apache ECharts application + Vitest parity tests |
| `dbt/` | dbt SQL models (`finance`, `sustainability`, `supply_chain`), seeds, macros, and integrity tests targeting DuckDB |
| `src/packagingco_insights/` | Installable Python analytics package and golden-reference EPR/TCO math |
| `scripts/` | `export_web_data.py` static warehouse/parity exporter and environment helpers |
| `tests/` | Automated Python `pytest` unit, DuckDB integration, and exporter checks |
| `.github/workflows/ci.yml` | Dual-job CI running Python 3.11/3.12 `pytest` + Node 22 `tsc` / `vitest` / `vite build` |

## Local Development

1. **Web frontend (`web/`):**

   ```bash
   cd web
   npm install
   npm run typecheck
   npm test
   npm run dev
   ```

2. **Python warehouse, exporter, and pytest suite (repo root):**

   ```bash
   pip install --no-deps -e .
   pytest -v
   python scripts/export_web_data.py
   ```

## License

MIT
