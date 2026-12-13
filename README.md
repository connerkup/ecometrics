# EcoMetrics - Packaging ESG, Financial Benchmarking & US EPR Simulator

[![CI](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml/badge.svg)](https://github.com/connerkup/ecometrics/actions/workflows/ci.yml)

Public-data packaging sustainability, financial benchmarking, and statutory Extended Producer Responsibility (EPR) economics platform combining real Ellen MacArthur Foundation disclosures, SEC EDGAR 10-K/20-F XBRL filings, US EPA GHGRP facility data, DuckDB, Python, React, and Apache ECharts.

- **Live Web App (Cloudflare Pages):** [https://ecometrics.connerkupferberg.com](https://ecometrics.connerkupferberg.com)
- **Quickstart:** [QUICKSTART.md](./QUICKSTART.md)
- **Legacy Synthetic Streamlit App:** `ecometrics/Home.py` (`ecometrics/portfolio.duckdb` + `scripts/export_web_data.py` preserved for backward compatibility)

## Real Public Data Pipeline (`scripts/fetch_real_data.py`)

Running `python scripts/fetch_real_data.py` ingests verifiable public sources into DuckDB (`data/ecometrics_real.duckdb`) and compact static JSON bundles (`web/public/data/real/`):

- **Ellen MacArthur Foundation Global Commitment 2026 (`emf_cpg.json`):** `2018-2025` plastic packaging tonnage, post-consumer recycled (PCR) %, design-for-recycling (D4R) %, and 17-resin portfolio mix mapped into 6 statutory EPR plastic tiers across 72 disclosing brand owners, retailers, and packaging producers.
- **SEC EDGAR CompanyFacts XBRL (`sec_financials.json`):** `2019-2025` annual USD 10-K / 20-F revenue, COGS, operating income (or GAAP EBIT fallback), and net income across 12 public packaging converters (`AMCR`, `BALL`, `GPK`, `PKG`, `IP`, `CCK`, `SW`, `SON`, `OI`, `SLGN`, `GEF`, `ATR`) and 10 public EMF-disclosing CPG/retail issuers (`KO`, `PEP`, `CL`, `MDLZ`, `KDP`, `SBUX`, `TGT`, `WMT`, `MKC`, `COTY`).
- **US EPA GHGRP Envirofacts (`epa_facilities.json`):** `2019-2023` direct Scope 1 GHG emissions across 376 US paperboard, paper, glass container, aluminum sheet/foil, plastics packaging/foam, and resin facilities, separating Fossil Scope 1 CO2e from Biogenic `BIOCO2`.
- **Statutory US EPR & Landed-TCO Engine (`resin_epr_rates.json`, `src/packagingco_insights/analysis/real_benchmarks.py`, `epr_economics.py`):** Models CAA Oregon 2026, CAA Colorado 2026, modeled California SB 54, and 3-state blended dues alongside packaging swap freight break-even analysis and browser-local custom BOM CSV uploads.

## Web Views & Modules

| View / Module | Location | What It Does |
|---|---|---|
| Overview | `web/src/views/OverviewView.tsx` | Unified EMF plastic, CPG EPR pressure, converter margins, and EPA facility snapshot |
| CPG EPR Benchmark | `web/src/views/CpgEprView.tsx` | 17-resin tier EPR fee simulator, covered-share sensitivity, and `2018-2025` trajectory explorer |
| Packaging Converters | `web/src/views/ConvertersView.tsx` | Audited SEC 10-K / 20-F peer financials (`2019-2025`) by primary packaging substrate |
| US Facilities | `web/src/views/FacilitiesView.tsx` | Real EPA GHGRP US plant emissions (`2019-2023`) with Fossil vs. Biogenic CO2 separation |
| TCO & Custom BOM | `web/src/views/TcoBomView.tsx` | Material swap freight-radius break-even TCO model and browser-local SKU BOM CSV calculator |
| Data & Sources | `web/src/views/SourcesView.tsx` | Source citations, audited vs. modeled methodology notes, and DuckDB schema explorer |

## Architecture

| Directory | Role |
|---|---|
| `web/` | 100% client-side Vite + React + TypeScript + Tailwind v4 + shadcn/ui + Apache ECharts app + Vitest tests |
| `src/packagingco_insights/` | Python analytics library (`real_benchmarks.py`, `epr_economics.py`) |
| `scripts/` | `fetch_real_data.py` public-data pipeline and legacy `export_web_data.py` |
| `tests/` | Automated Python `pytest` checks covering real datasets, EPR parity, and legacy dbt marts |
| `dbt/` & `ecometrics/` | Preserved synthetic `PackagingCo` dbt warehouse and Streamlit Cloud app |
| `.github/workflows/ci.yml` | Dual-job CI running Python 3.11/3.12 `pytest` and Node 22 `typecheck` / `vitest` / `vite build` |

## Local Development

1. **Web frontend (`web/`):**

   ```bash
   cd web
   npm install
   npm run typecheck
   npm test
   npm run dev
   ```

2. **Refresh real public datasets & run Python tests (repo root):**

   ```bash
   pip install --no-deps -e .
   pytest -v
   python scripts/fetch_real_data.py --refresh-emf
   ```

## License

MIT
