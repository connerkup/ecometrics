import { ArrowRight } from "lucide-react";
import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { StoryNext } from "@/components/ui/story-next";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { formatCompactNumber } from "@/lib/format";
import type {
  CaaEprSchedulesDataset,
  CompositeMetricsDataset,
  DownstreamEconomicsDataset,
  EmfDataset,
  EpaDataset,
  EpaPackagingFateDataset,
  PoliticalEconomyDataset,
  ResinEprRatesConfig,
  SecDataset,
} from "@/lib/realTypes";
import type { TcoTabId } from "@/views/TcoBomView";

interface OverviewViewProps {
  emf: EmfDataset;
  sec: SecDataset;
  epa: EpaDataset;
  resinRates: ResinEprRatesConfig;
  caaSchedules?: CaaEprSchedulesDataset;
  epaFate: EpaPackagingFateDataset;
  downstream: DownstreamEconomicsDataset;
  policy: PoliticalEconomyDataset;
  composite: CompositeMetricsDataset;
  onNavigate: (view: ViewId, tcoTab?: TcoTabId) => void;
}

const SHORT_CPG_NAMES: Record<string, string> = {
  KO: "Coca-Cola",
  PEP: "PepsiCo",
  WMT: "Walmart",
  CL: "Colgate",
  KDP: "Keurig Dr Pepper",
  MDLZ: "Mondelez",
  SBUX: "Starbucks",
  TGT: "Target",
  MKC: "McCormick",
  COTY: "Coty",
};

function formatPVal(p: number | null | undefined): string {
  if (p === null || p === undefined) return "n/a";
  if (p < 0.0001) return "p < 0.0001";
  return `p = ${p.toFixed(3)}`;
}

const SHORT_CHAIN_LABELS: Record<string, string> = {
  "National Waste & Landfill Giants (WM, RSG, WCN)": "Big-3\nWaste",
  "Branded CPGs (ex-Retail)": "Brand\nCPGs",
  "Packaging Converters": "Converters",
  "General Retailers (WMT, TGT)": "Retailers",
  "Northeast MRF-Exposed Roll-Up (CWST, n=1)": "CWST\n(n=1)",
};

function VerifyLink({
  label,
  onClick,
}: {
  label: string;
  onClick: () => void;
}) {
  return (
    <div className="flex justify-end">
      <button
        type="button"
        onClick={onClick}
        className="inline-flex items-center gap-1.5 text-xs font-medium text-teal-700 hover:text-teal-900 cursor-pointer transition-colors"
      >
        <span>{label}</span>
        <ArrowRight className="h-3.5 w-3.5" />
      </button>
    </div>
  );
}

export function OverviewView({
  emf,
  sec,
  epa,
  resinRates,
  caaSchedules,
  epaFate,
  downstream,
  policy,
  composite,
  onNavigate,
}: OverviewViewProps) {
  const [act1Mode, setAct1Mode] = useState<"per-gdp" | "tons">("per-gdp");
  const [act2Deflator, setAct2Deflator] = useState<"sector" | "cpiu" | "food">("sector");
  const [act5Schedule, setAct5Schedule] = useState<
    "california_2027" | "colorado_2027" | "oregon_2027" | "oregon_2027_base"
  >("california_2027");

  const {
    macro_decoupling: macro,
    cpg_real_decoupling: cpgDecouple,
    externality_ledger: ledger,
    pigouvian_and_bale_ratios: ratios,
    mrf_macro_correlations: mrfCorr,
    policy_incentives: policySummary,
  } = composite;

  const paperFate = useMemo(
    () => epaFate.materials.find((m) => m.key === "paper_paperboard"),
    [epaFate.materials]
  );
  const plasticFate = useMemo(
    () => epaFate.materials.find((m) => m.key === "plastic"),
    [epaFate.materials]
  );
  const totalFate = useMemo(
    () => epaFate.materials.find((m) => m.key === "total_cp"),
    [epaFate.materials]
  );

  const brandOnly = cpgDecouple.consistent_2018_2025.brands_and_retailers_only;
  const nrel = downstream.published_benchmarks.nrel_landfilled_plastics_2022;
  const trp = downstream.published_benchmarks.trp_residential_capture_2024;
  const big3Tier = ledger.value_chain_margins.find((m) => m.layer.includes("Waste & Landfill"));
  const convTier = ledger.value_chain_margins.find((m) => m.layer === "Packaging Converters");
  const brandTier = ledger.value_chain_margins.find((m) => m.layer.includes("Branded CPGs"));
  const retailTier = ledger.value_chain_margins.find((m) => m.layer.includes("General Retailers"));
  const cwstTier = ledger.value_chain_margins.find((m) => m.layer.includes("CWST"));
  const wasteGiantsMargin = big3Tier?.median_op_margin_pct ?? 18.06;
  const converterMargin = convTier?.median_op_margin_pct ?? 9.29;
  const tenCentAvg = policySummary.deposit_vs_non_deposit.ten_cent_states_avg_2025_pct ?? 83.0;
  const tenCentExCtAvg = policySummary.deposit_vs_non_deposit.ten_cent_ex_ct_avg_2025_pct ?? 78.5;
  const nonDepositAvg = policySummary.deposit_vs_non_deposit.non_deposit_avg_pct;
  const macroSummary = macro.summary;
  const erefNomChg = ledger.municipal_and_material_loss.eref_tip_fee_nominal_chg_2018_2024_pct;
  const erefRealChg = ledger.municipal_and_material_loss.eref_tip_fee_real_cpiu_chg_2018_2024_pct;

  // Act 1 Chart: Proportional calendar-year axis (1960-2018)
  const act1Option = useMemo(() => {
    const isPerGdp = act1Mode === "per-gdp";
    const paperData = isPerGdp
      ? macro.yearly_series.map((r) => [r.year, r.paper_lf_t_per_bn_gdp])
      : (paperFate?.by_year ?? []).map((r) => [r.year, Number((r.landfilled_kt / 1000).toFixed(2))]);
    const plasticData = isPerGdp
      ? macro.yearly_series.map((r) => [r.year, r.plastic_lf_t_per_bn_gdp])
      : (plasticFate?.by_year ?? []).map((r) => [r.year, Number((r.landfilled_kt / 1000).toFixed(2))]);

    return {
      tooltip: {
        trigger: "axis",
        formatter: (params: Array<{ seriesName: string; data: [number, number] }>) => {
          const yr = params[0]?.data?.[0] ?? "";
          const lines = params.map(
            (p) => `${p.seriesName}: ${isPerGdp ? `${p.data[1].toLocaleString()} t` : `${p.data[1]}M t`}`
          );
          return `<div class="text-xs font-medium">${yr}</div>${lines.join("<br/>")}`;
        },
      },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 16, right: 20, top: 82, bottom: 26, containLabel: true },
      xAxis: {
        type: "value",
        min: 1960,
        max: 2018,
        interval: 10,
        axisLabel: { formatter: (v: number) => String(Math.round(v)) },
      },
      yAxis: {
        type: "value",
        name: isPerGdp ? "Tons / $1B GDP" : "Million short tons",
        nameTextStyle: { fontSize: 10, align: "left", padding: [0, 0, 4, 0] },
        axisLabel: {
          formatter: (v: number) => (isPerGdp ? formatCompactNumber(v) : `${v}M`),
        },
      },
      series: [
        {
          name: "Paperboard Landfilled",
          type: "line",
          smooth: false,
          symbolSize: 6,
          data: paperData,
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
        {
          name: "Plastic Landfilled",
          type: "line",
          smooth: false,
          symbolSize: 6,
          data: plasticData,
          itemStyle: { color: "#B45309" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [macro.yearly_series, paperFate, plasticFate, act1Mode]);

  // Act 2 Chart: Nominal vs CPI-deflated CPG Plastic Intensity Change
  const act2Option = useMemo(() => {
    const getReal = (r: (typeof cpgDecouple.cpi_deflated_cpg_panel)[number]) => {
      if (act2Deflator === "sector") {
        return r.real_sector_kg_per_1k_chg_pct ?? r.real_food_kg_per_1k_chg_pct;
      }
      if (act2Deflator === "food") return r.real_food_kg_per_1k_chg_pct;
      return r.real_cpiu_kg_per_1k_chg_pct;
    };
    const rows = [...cpgDecouple.cpi_deflated_cpg_panel].sort((a, b) => getReal(b) - getReal(a));
    const realVals = rows.map(getReal);

    return {
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "shadow" },
        formatter: (params: Array<{ seriesName: string; name: string; value: number }>) => {
          const lines = params.map(
            (p) => `${p.seriesName}: ${p.value > 0 ? "+" : ""}${p.value.toFixed(1)}%`
          );
          return `<div class="text-xs font-medium">${params[0]?.name ?? ""}</div>${lines.join("<br/>")}`;
        },
      },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 16, right: 24, top: 62, bottom: 26, containLabel: true },
      xAxis: {
        type: "value",
        axisLabel: {
          hideOverlap: true,
          formatter: (v: number) => `${v > 0 ? "+" : ""}${v}%`,
        },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: rows.map((r) => `${SHORT_CPG_NAMES[r.ticker] ?? r.ticker} (${r.start_year}-${String(r.end_year).slice(2)})`),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Claimed (Before Inflation)",
          type: "bar",
          data: rows.map((r) => r.nominal_kg_per_1k_chg_pct),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 2, 2] },
        },
        {
          name:
            act2Deflator === "sector"
              ? "After Sector CPI (Teal=Cut, Amber=Rose)"
              : act2Deflator === "food"
                ? "After Grocery Inflation (Teal=Cut, Amber=Rose)"
                : "After CPI-U Inflation (Teal=Cut, Amber=Rose)",
          type: "bar",
          itemStyle: { color: "#0F766E", borderRadius: [2, 2, 2, 2] },
          data: realVals.map((val) => ({
            value: val,
            itemStyle: {
              color: val > 0 ? "#B45309" : "#0F766E",
              borderRadius: [2, 2, 2, 2],
            },
          })),
        },
      ],
    };
  }, [cpgDecouple.cpi_deflated_cpg_panel, act2Deflator]);

  // Act 3 Left: FY2025 SEC 5-Tier EBIT Margin vs ROIC
  const act3MarginOption = useMemo(() => {
    const items = ledger.value_chain_margins;
    return {
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "shadow" },
        formatter: (params: Array<{ seriesName: string; name: string; value: number }>) => {
          const lines = params.map((p) => `${p.seriesName}: ${p.value.toFixed(1)}%`);
          return `<div class="text-xs font-medium">${params[0]?.name?.replace(/\n/g, " ") ?? ""}</div>${lines.join("<br/>")}`;
        },
      },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 16, right: 16, top: 38, bottom: 38, containLabel: true },
      xAxis: {
        type: "category",
        data: items.map((i) => SHORT_CHAIN_LABELS[i.layer] ?? i.layer),
        axisLabel: { fontSize: 10, interval: 0, lineHeight: 13 },
      },
      yAxis: {
        type: "value",
        axisLabel: { formatter: "{value}%" },
      },
      series: [
        {
          name: "EBIT Margin (%)",
          type: "bar",
          data: items.map((i) => i.median_op_margin_pct),
          itemStyle: { color: "#94A3B8", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "ROIC (%)",
          type: "bar",
          data: items.map((i) => ({
            value: i.median_roic_pct ?? 0,
            itemStyle: {
              color: i.layer.includes("CWST") ? "#B45309" : "#0F766E",
              borderRadius: [2, 2, 0, 0],
            },
          })),
        },
      ],
    };
  }, [ledger.value_chain_margins]);

  // Act 3 Right: NERC MRF Net Commodity Resale Value vs Sorting Cost Benchmark
  const act3MrfOption = useMemo(() => {
    const qs = mrfCorr.quarters;
    const benchCost = mrfCorr.processing_cost_benchmark_usd_per_ton;
    return {
      tooltip: {
        trigger: "axis",
        formatter: (params: Array<{ name: string; value: number }>) => {
          const p = params[0];
          return p ? `${p.name}: $${p.value.toFixed(2)}/ton net bale revenue` : "";
        },
      },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 16, right: 18, top: 48, bottom: 28, containLabel: true },
      xAxis: {
        type: "category",
        data: qs.map((q) => q.quarter),
        axisLabel: { fontSize: 10, hideOverlap: true },
      },
      yAxis: {
        type: "value",
        axisLabel: { formatter: "${value}" },
      },
      series: [
        {
          name: "Net MRF Resale Value After Contamination ($/ton)",
          type: "line",
          smooth: false,
          data: qs.map((q) => q.with_residuals_usd_per_ton),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
          markLine: {
            symbol: "none",
            lineStyle: { type: "dashed", color: "#B45309", width: 1.5 },
            label: {
              formatter: `Sorting Cost: $${benchCost.toFixed(0)}/t`,
              position: "insideEndTop",
              fontSize: 10,
              color: "#B45309",
            },
            data: [{ yAxis: benchCost }],
          },
        },
      ],
    };
  }, [mrfCorr]);

  // Act 4 Left: Share of Curbside Landfill Weight vs Share of Lost Climate Benefit
  const act4LeverageOption = useMemo(() => {
    const streams = ratios.stream_carbon_leverage.filter(
      (s) => s.carbon_opp_share_pct !== null && s.modeled_curbside_mass_share_pct !== null
    );
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 16, right: 16, top: 62, bottom: 38, containLabel: true },
      xAxis: {
        type: "category",
        data: streams.map((s) =>
          s.stream === "Paper & Paperboard" ? "Paper &\nPaperboard" : s.stream.replace(" (C&P)", "")
        ),
        axisLabel: { fontSize: 10, interval: 0, lineHeight: 13 },
      },
      yAxis: {
        type: "value",
        axisLabel: { formatter: "{value}%" },
      },
      series: [
        {
          name: "Share of Curbside Landfill Weight",
          type: "bar",
          data: streams.map((s) => s.modeled_curbside_mass_share_pct ?? s.landfill_mass_share_pct),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Share of Missed Carbon Savings",
          type: "bar",
          data: streams.map((s) => s.carbon_opp_share_pct ?? 0),
          itemStyle: { color: "#0F766E", borderRadius: [2, 2, 0, 0] },
        },
      ],
    };
  }, [ratios.stream_carbon_leverage]);

  // Act 5 Left: State Bottle Deposit Return Rates vs Non-Deposit Baseline
  const act5DepositOption = useMemo(() => {
    const reporting = policy.us_deposit_systems.states
      .filter((s) => s.rate_2025_pct !== null)
      .sort((a, b) => (b.rate_2025_pct ?? 0) - (a.rate_2025_pct ?? 0));
    return {
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "shadow" },
        formatter: (params: Array<{ name: string; value: number }>) =>
          `${params[0]?.name}: ${params[0]?.value}% returned for recycling (2025)`,
      },
      grid: { left: 16, right: 24, top: 36, bottom: 26, containLabel: true },
      xAxis: {
        type: "value",
        max: 100,
        axisLabel: { hideOverlap: true, formatter: "{value}%" },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: reporting.map(
          (s) => `${s.state_abbr}${s.state_abbr === "CT" ? "*" : ""} (${s.deposit_cents}c)`
        ),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "2025 Redemption Rate",
          type: "bar",
          data: reporting.map((s) => ({
            value: s.rate_2025_pct ?? 0,
            itemStyle: {
              color: s.deposit_cents >= 10 ? "#0F766E" : "#64748B",
              borderRadius: [0, 2, 2, 0],
            },
          })),
          markLine: {
            symbol: "none",
            lineStyle: { type: "dashed", color: "#B45309", width: 1.5 },
            label: {
              formatter: `No-deposit US avg: ${nonDepositAvg}%`,
              position: "start",
              distance: 6,
              fontSize: 10,
              color: "#B45309",
            },
            data: [{ xAxis: nonDepositAvg }],
          },
        },
      ],
    };
  }, [policy.us_deposit_systems.states, nonDepositAvg]);

  const signedFlippedCount = useMemo(
    () =>
      cpgDecouple.cpi_deflated_cpg_panel.filter((r) =>
        act2Deflator === "sector"
          ? (r.decoupling_sign_flipped_by_sector_cpi ?? r.decoupling_sign_flipped_by_food_cpi)
          : act2Deflator === "food"
            ? r.decoupling_sign_flipped_by_food_cpi
            : r.decoupling_sign_flipped_by_cpiu
      ).length,
    [cpgDecouple.cpi_deflated_cpg_panel, act2Deflator]
  );

  const paperCap = macro.incremental_capture_1980_2018.find(
    (r) => r.material === "paper_paperboard"
  );
  const plasticCap = macro.incremental_capture_1980_2018.find((r) => r.material === "plastic");
  const mrfLatest = mrfCorr.quarters[mrfCorr.quarters.length - 1];
  const mrfPeak = mrfCorr.quarters.reduce((best, q) =>
    q.with_residuals_usd_per_ton > best.with_residuals_usd_per_ton ? q : best
  );

  const orPolicyCount = policySummary.epr_legislation.enacted_state_count;
  const publishedScheduleCount = policySummary.epr_legislation.published_schedule_state_count ?? 4;
  const anyPolicyPct = policySummary.epr_legislation.combined_drs_or_epr_us_pop_share_pct;

  const activePolymerRows =
    ratios.polymer_pigouvian_by_schedule?.[act5Schedule] ?? ratios.polymer_pigouvian_ratios;
  const coRows = ratios.polymer_pigouvian_by_schedule?.colorado_2027 ?? [];
  const orFinalRows = ratios.polymer_pigouvian_by_schedule?.oregon_2027 ?? [];
  const orBaseRows = ratios.polymer_pigouvian_by_schedule?.oregon_2027_base ?? [];
  const coPsRow = coRows.find((r) => r.polymer.includes("PS"));
  const coLdpeRow = coRows.find((r) => r.polymer.includes("LDPE"));
  const orLdpeFinalRow = orFinalRows.find((r) => r.polymer.includes("LDPE"));
  const orPlaFinalRow = orFinalRows.find((r) => r.polymer.includes("PLA"));
  const orPlaBaseRow = orBaseRows.find((r) => r.polymer.includes("PLA"));
  const orPetFinalRow = orFinalRows.find((r) => r.polymer === "PET");
  const aluLeverage = ratios.stream_carbon_leverage.find((s) => s.stream.includes("Aluminum"));
  const glassLeverage = ratios.stream_carbon_leverage.find((s) => s.stream.includes("Glass"));
  const koPanel = cpgDecouple.cpi_deflated_cpg_panel.find((r) => r.ticker === "KO");
  const tgtPanel = cpgDecouple.cpi_deflated_cpg_panel.find((r) => r.ticker === "TGT");
  const coRateSpread =
    koPanel && tgtPanel && koPanel.co_2027_rate_per_lb > 0
      ? tgtPanel.co_2027_rate_per_lb / koPanel.co_2027_rate_per_lb
      : 3.4;
  const cpgPanelCount = cpgDecouple.cpi_deflated_cpg_panel.length;
  const secCpgCount = sec.companies.filter((c) => c.cohort === "cpg").length;

  const act5HeadlineBySchedule: Record<
    typeof act5Schedule,
    { title: string; subtitle: string }
  > = {
    california_2027: {
      title: "California's flat +$0.29/lb plastic tax floors all resins at $0.39-$0.55/lb",
      subtitle:
        "2027 Prelim includes $0.03 Reuse + $0.26 PPMF weight surcharge (+$0.001/component fee) vs $0.01-$0.025/lb metal & fiber",
    },
    colorado_2027: {
      title: `Colorado 2027 dues hit $${coPsRow ? coPsRow.rate_usd_per_lb.toFixed(2) : "2.09"}/lb on EPS (${coLdpeRow?.epr_to_bale_value_ratio ? `${coLdpeRow.epr_to_bale_value_ratio.toFixed(1)}x` : "17.1x"} scrap on PE film)`,
      subtitle:
        "92c of every $1 funds collection & MRFs; steepest recyclability spread ($0.18 PET to $2.09 EPS foodservice)",
    },
    oregon_2027: {
      title: `Oregon 2027 net fees cut PE film to $${orLdpeFinalRow ? orLdpeFinalRow.rate_usd_per_lb.toFixed(2) : "0.12"}/lb, yet rigid PLA still pays ${orPlaFinalRow?.epr_to_carbon_value_ratio ? `${orPlaFinalRow.epr_to_carbon_value_ratio.toFixed(2)}x` : "1.40x"} mfg carbon cost`,
      subtitle:
        "Final 2027 invoiced rates after $80M reserve drawdown (Aluminum -$0.09/lb, Clear HDPE -$0.04/lb credits)",
    },
    oregon_2027_base: {
      title: `Oregon 2027 pre-reserve base rates tax rigid PLA at $${orPlaBaseRow ? orPlaBaseRow.rate_usd_per_lb.toFixed(2) : "0.81"}/lb (${orPlaBaseRow?.epr_to_carbon_value_ratio ? `${orPlaBaseRow.epr_to_carbon_value_ratio.toFixed(2)}x` : "2.57x"} mfg carbon cost)`,
      subtitle: "Underlying steady-state cost allocation before one-time ~$80M reserve credit",
    },
  };

  const caaLineCount = caaSchedules?.total_published_line_items ?? 226;
  const activeResinSchedCount = Object.keys(resinRates.schedules).length;

  return (
    <div className="space-y-8 max-w-6xl">
      {/* Thesis Hero */}
      <header className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="text-[11px] font-medium uppercase tracking-wider text-teal-700">
            Public Filings, EPA &amp; Market Audit ({emf.company_count} Brands · {sec.company_count + downstream.sec_waste_operators.company_count} SEC Filers · {epa.facility_count} Active Plants · 1,333 Landfills)
          </div>
          <a
            href="/paper/Kupferberg_2026_US_Packaging_Political_Economy.pdf"
            target="_blank"
            rel="noreferrer"
            className="text-xs font-medium text-teal-700 hover:text-teal-900 underline underline-offset-2"
          >
            Working Paper (PDF)
          </a>
        </div>
        <h1 className="text-2xl font-semibold tracking-tight text-slate-900">
          Why America Throws Away $7 Billion in Plastic Every Year
        </h1>
        <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
          Over the past 58 years, the United States solved packaging landfill growth for paper, steel, and glass. Only plastics stayed broken. Federal waste audits, corporate earnings filings, and state recycling laws show this is not because people stopped caring: the companies choosing packaging keep the savings of cheap plastic, local cities eat the sorting losses, and landfill operators earn the highest margins in the supply chain.
        </p>

        <MetricStrip
          items={[
            {
              label: "Cardboard Landfilled Since 1980",
              value: `${paperFate?.summary.landfilled_vs_peak_pct.toFixed(1) ?? "-65.7"}%`,
              detail: `${paperFate?.summary.recycling_rate_2018_pct.toFixed(1) ?? "80.9"}% recycled today (EPA)`,
              tone: "positive",
            },
            {
              label: "US Plastic Buried Each Year",
              value: `${(nrel.total_landfilled_kt / 1000).toFixed(1)}M t`,
              detail: `$${nrel.estimated_lost_market_value_usd_billions.toFixed(1)}B/yr lost scrap (2019 USD, NREL)`,
              tone: "amber",
            },
            {
              label: "Landfill Giant Profit Margin",
              value: `${wasteGiantsMargin.toFixed(1)}%`,
              detail: `Nearly 2x packaging makers (${converterMargin.toFixed(1)}%, SEC)`,
            },
            {
              label: "Bottle Return With 10c Deposit",
              value: `${tenCentExCtAvg.toFixed(1)}%`,
              detail: `ex-CT (${tenCentAvg.toFixed(0)}% w/ CT) vs ${nonDepositAvg.toFixed(0)}% w/o deposit`,
              tone: "positive",
            },
          ]}
        />
      </header>

      {/* ACT 1 */}
      <section className="border-t border-slate-200 pt-7 space-y-4">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
            Act 1 · The 58-Year Split
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            America already proved growth does not require bigger dumps, everywhere except plastic
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            As the real US economy grew {(macroSummary?.real_gdp_growth_1960_2018_pct ?? 472.7).toFixed(0)}% from 1960 to 2018, total packaging buried in landfills actually peaked in 1980 and fell {Math.abs(totalFate?.summary.landfilled_vs_peak_pct ?? 29.6).toFixed(0)}%. For every new ton of paper and cardboard produced since 1980, recycling absorbed {paperCap?.incremental_capture_pct?.toFixed(0) ?? "172"}% of the growth and pulled {(macroSummary?.paper_pulled_from_landfills_1980_2018_mmt ?? 12.3).toFixed(1)}M tons back out of landfills. For plastic, {plasticCap?.incremental_landfill_pct?.toFixed(0) ?? "61"}% of every new ton went straight into a dump.
          </p>
        </div>

        <Card>
          <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
            <div>
              <CardTitle>
                Since 1980, cardboard going to landfills per $1B of economic output fell {Math.abs(macroSummary?.paper_lf_per_gdp_1980_2018_chg_pct ?? -87.7).toFixed(0)}% while plastic rose {(macroSummary?.plastic_lf_per_gdp_1980_2018_chg_pct ?? 9.2).toFixed(0)}%
              </CardTitle>
              <CardDescription>
                US packaging landfilled (US EPA SMM 1960-2018 normalized by World Bank constant-2015 USD GDP; per-capita packaging peaked in {macroSummary?.cp_peak_year ?? 2000} at {Math.round(macroSummary?.cp_peak_lb_per_capita ?? 538)} lb)
              </CardDescription>
            </div>
            <Tabs value={act1Mode} onValueChange={(v) => setAct1Mode(v as "per-gdp" | "tons")}>
              <TabsList className="border-b-0">
                <TabsTrigger value="per-gdp">Per $1B Economy</TabsTrigger>
                <TabsTrigger value="tons">Total Tons</TabsTrigger>
              </TabsList>
            </Tabs>
          </CardHeader>
          <CardContent>
            <EChart
              option={act1Option}
              height={305}
              ariaLabel="1960 to 2018 paper versus plastic packaging landfilled"
            />
          </CardContent>
        </Card>
      </section>

      {/* ACT 2 */}
      <section className="border-t border-slate-200 pt-7 space-y-4">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
            Act 2 · The Voluntary Pledge Illusion
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            Did major consumer brands shrink plastic per sale, or did grocery prices just go up 30%?
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            Removing merger distortions (Amcor acquiring Berry Global) leaves {brandOnly.company_count} consistent consumer brands that held total plastic flat ({brandOnly.weight_chg_pct.toFixed(1)}%) and raised recycled content ({brandOnly.weighted_pcr_2018_pct.toFixed(1)}% to {brandOnly.weighted_pcr_2025_pct.toFixed(1)}%), cutting virgin plastic {Math.abs(brandOnly.virgin_chg_pct).toFixed(0)}%. But when companies report "plastic per dollar of revenue" during a sharp inflation wave, raising prices makes packaging look lighter on paper. Deflating each firm&apos;s own reporting window flips {signedFlippedCount} of {cpgPanelCount} multi-year public US brands from "improving" to "getting more plastic-intensive."
          </p>
        </div>

        <Card>
            <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
              <div>
                <CardTitle>
                  {act2Deflator === "sector"
                    ? "Under sector-matched inflation, Coca-Cola, Starbucks & McCormick used more plastic per sale"
                    : "In CPI-U / Grocery dollars, 4 of 9 major brands used more plastic per sale, not less"}
                </CardTitle>
                <CardDescription>
                  % change in plastic weight per $1,000 revenue (SEC 10-K + EMF 2026) before vs after firm-window US BLS inflation adjustment
                </CardDescription>
              </div>
              <Tabs value={act2Deflator} onValueChange={(v) => setAct2Deflator(v as "sector" | "cpiu" | "food")}>
                <TabsList className="border-b-0">
                  <TabsTrigger value="sector">Sector CPI</TabsTrigger>
                  <TabsTrigger value="cpiu">CPI-U</TabsTrigger>
                  <TabsTrigger value="food">Grocery CPI</TabsTrigger>
                </TabsList>
              </Tabs>
            </CardHeader>
          <CardContent>
            <EChart
              option={act2Option}
              height={320}
              ariaLabel="Nominal versus inflation-adjusted plastic intensity across 9 public CPG brands"
            />
          </CardContent>
        </Card>

        <VerifyLink
          label="Verify all 72 brands & model producer fees in Brand EPR"
          onClick={() => onNavigate("cpg-epr")}
        />
      </section>

      {/* ACT 3 */}
      <section className="border-t border-slate-200 pt-7 space-y-4">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
            Act 3 · Follow the Money
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            Why landfills earn 18% margins while recycling sorting plants lose money on every ton
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            In FY2025 SEC 10-K filings, national landfill operators (WM, Republic Services, Waste Connections) earn {wasteGiantsMargin.toFixed(1)}% EBIT and {(big3Tier?.median_ebitda_margin_pct ?? 30.8).toFixed(1)}% EBITDA margins on heavy CapEx intensity, delivering {(big3Tier?.median_roic_pct ?? 10.4).toFixed(1)}% ROIC vs {(convTier?.median_roic_pct ?? 7.3).toFixed(1)}% for packaging converters ({converterMargin.toFixed(1)}% EBIT), {(brandTier?.median_roic_pct ?? 12.3).toFixed(1)}% for asset-light branded CPGs, and {(retailTier?.median_roic_pct ?? 16.2).toFixed(1)}% for retailers (vs {(cwstTier?.median_roic_pct ?? 1.6).toFixed(1)}% ROIC at NE roll-up Casella with 16.7% D&amp;A); stripping acquisition goodwill &amp; intangibles widens landfills&apos; Tangible ROIC advantage to {(big3Tier?.median_rotic_pct ?? 24.2).toFixed(1)}% vs {(convTier?.median_rotic_pct ?? 13.3).toFixed(1)}%. Landfill gate fees rose {erefNomChg.toFixed(1)}% nominally from 2018 to 2024 ({erefRealChg.toFixed(1)}% real in CPI-U terms), while MRF resale revenue tracks spot recovered paper (r = {mrfCorr.correlations.r_mrf_net_vs_wastepaper_wpu0912?.toFixed(2)}, {formatPVal(mrfCorr.correlations.p_mrf_net_vs_wastepaper_wpu0912)}; ex-2023-gap normalized diff r = {mrfCorr.correlations.r_diff_norm_mrf_net_vs_wastepaper_wpu0912?.toFixed(2) ?? "0.81"}, n = {mrfCorr.correlations.diff_pair_count_ex_2023_gap ?? 10}), sinking to ${mrfLatest.with_residuals_usd_per_ton.toFixed(0)}/ton against ~$90 sorting costs in late 2025.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>Landfills beat converters on both cash margin (30.8% EBITDA) &amp; ROIC (10.4% vs 7.3%)</CardTitle>
              <CardDescription>FY2025 median EBIT margin &amp; ROIC across 5 separated SEC cohorts (26 filers)</CardDescription>
            </CardHeader>
            <CardContent>
              <EChart
                option={act3MarginOption}
                height={285}
                ariaLabel="Operating profit margins across landfills, brands, converters, and sorting operators"
              />
            </CardContent>
          </Card>
          <Card>
            <CardHeader>
              <CardTitle>
                Sorted bale resale fell from ${mrfPeak.with_residuals_usd_per_ton.toFixed(0)} to ${mrfLatest.with_residuals_usd_per_ton.toFixed(0)}/ton, leaving a ${(mrfCorr.processing_cost_benchmark_usd_per_ton - mrfLatest.with_residuals_usd_per_ton).toFixed(0)}/ton hole
              </CardTitle>
              <CardDescription>
                Northeast sorting plant (MRF) net bale revenue after contamination vs ~$90/ton sorting cost (NERC n={mrfCorr.correlations.quarter_count} quarters, 2023 omitted; trash drag hit {mrfLatest.contamination_tax_pct.toFixed(0)}% in Q4 2025)
              </CardDescription>
            </CardHeader>
            <CardContent>
              <EChart
                option={act3MrfOption}
                height={285}
                ariaLabel="Quarterly MRF blended commodity value versus sorting cost"
              />
            </CardContent>
          </Card>
        </div>

        <VerifyLink
          label="Compare all 12 packaging makers & 4 waste operators in Converters & Waste"
          onClick={() => onNavigate("converters")}
        />
      </section>

      {/* ACT 4 */}
      <section className="border-t border-slate-200 pt-7 space-y-4">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
            Act 4 · The Climate Twist
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            Buried plastic does not rot into methane, and throwing away aluminum wastes 10x more carbon
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            In a landfill, plastic sits nearly inert (0.02 tons CO2e per ton); the {ledger.downstream_landfills.ch4_co2e_mmt}M tons of US landfill methane come from rotting food and paper. Plastic&apos;s real carbon damage happens earlier inside {ledger.upstream_plants.resin_plant_count} active chemical resin plants ({ledger.upstream_plants.resin_plants_fossil_mmt}M tons CO2, {ledger.upstream_plants.resin_to_plastic_mfg_multiple ?? 39}x downstream plastic/foam packaging factories) and as buried hydrocarbon energy. Meanwhile, because smelting new aluminum is so energy-intensive, recycling 1 million tons of landfilled aluminum saves almost as much carbon as recycling all 10 million tons of landfilled packaging plastic.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>Aluminum is {aluLeverage?.modeled_curbside_mass_share_pct?.toFixed(1) ?? "4.3"}% of curbside weight but {aluLeverage?.carbon_opp_share_pct?.toFixed(1) ?? "21.5"}% of missed carbon savings</CardTitle>
              <CardDescription>5 curbside-modeled streams ({ratios.modeled_curbside_share_of_total_cp_pct ?? 76.9}% of 30.5M t EPA C&amp;P; Wood 22.3% &amp; Other 0.9% excluded from MRF denominator)</CardDescription>
            </CardHeader>
            <CardContent>
              <EChart
                option={act4LeverageOption}
                height={290}
                ariaLabel="Share of curbside landfill weight versus share of missed climate savings by material"
              />
            </CardContent>
          </Card>
          <Card>
            <CardHeader>
              <CardTitle>Who holds the profits vs who holds the unpriced public bill?</CardTitle>
              <CardDescription>
                2025 USD SC-GHG at 2.0% via GDP deflator (${ledger.sc_ghg_2025_usd_basis?.sc_co2_2025_usd_per_mt.toFixed(0) ?? "257"}/t CO2, ${formatCompactNumber(ledger.sc_ghg_2025_usd_basis?.sc_ch4_2025_usd_per_mt ?? 2447)}/t CH4; avoids {ledger.downstream_landfills.naive_overstatement_multiple}x CO2e overstatement)
              </CardDescription>
            </CardHeader>
            <CardContent>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Entity-Matched Layer</TableHead>
                    <TableHead className="text-right">Unpriced Annual Cost</TableHead>
                    <TableHead className="text-right">Matched Op. Profit</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">Matched SEC Converter Plants ({ledger.upstream_plants.matched_converter_facility_count} sites)</div>
                      <div className="text-[11px] text-slate-500">{ledger.upstream_plants.matched_converter_fossil_mmt}M t Scope 1 CO2e @ ${ledger.sc_ghg_2025_usd_basis?.sc_co2_2025_usd_per_mt.toFixed(0) ?? "257"}/t (2025 USD)</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.upstream_plants.matched_converter_externality_2025_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      ${ledger.upstream_plants.converter_op_income_usd_b.toFixed(1)}B ({ledger.upstream_plants.matched_converter_externality_to_profit_pct.toFixed(0)}% of EBIT)
                    </TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">All US Packaging-Chain Plants ({ledger.upstream_plants.active_facility_count} active)</div>
                      <div className="text-[11px] text-slate-500">{ledger.upstream_plants.fossil_co2e_mmt}M t CO2e (2.5%-1.5% range: ${ledger.upstream_plants.climate_externality_sensitivity_usd_b["2.5%"]?.toFixed(1)}B-${ledger.upstream_plants.climate_externality_sensitivity_usd_b["1.5%"]?.toFixed(1)}B)</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.upstream_plants.climate_externality_2025_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right text-xs text-slate-500">
                      Incl. {ledger.upstream_plants.resin_plant_count} resin plants
                    </TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">US Municipal Landfills (1,333 sites)</div>
                      <div className="text-[11px] text-slate-500">{ledger.downstream_landfills.physical_ch4_mmt}M t CH4 + {ledger.downstream_landfills.fossil_co2_mmt}M t CO2 (2.5%-1.5%: ${ledger.downstream_landfills.gas_specific_sensitivity_usd_b["2.5%"]?.toFixed(1)}B-${ledger.downstream_landfills.gas_specific_sensitivity_usd_b["1.5%"]?.toFixed(1)}B)</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.downstream_landfills.gas_specific_externality_2025_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular text-xs">
                      ${ledger.downstream_landfills.big3_waste_op_income_usd_b.toFixed(1)}B (Big-3 only)
                    </TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">Landfilled US Plastic ({(ledger.municipal_and_material_loss.nrel_landfilled_metric_kt / 1000).toFixed(1)}M t)</div>
                      <div className="text-[11px] text-slate-500">Scrap (2019 USD) · ${(ledger.municipal_and_material_loss.nrel_landfilled_short_tons_kt / 1000).toFixed(1)}M st tipping (2024 USD)</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.municipal_and_material_loss.nrel_lost_plastic_value_2019_usd_b.toFixed(1)}B / ${ledger.municipal_and_material_loss.municipal_plastic_tipping_2024_usd_b.toFixed(2)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular text-xs">
                      ${ledger.municipal_and_material_loss.cpg_op_income_usd_b.toFixed(1)}B ({secCpgCount} CPGs)
                    </TableCell>
                  </TableRow>
                </TableBody>
              </Table>
            </CardContent>
          </Card>
        </div>

        <VerifyLink
          label={`Audit ${epa.facility_count} active US plants, 1,333 landfills & WARM carbon factors in Plants & Landfills`}
          onClick={() => onNavigate("facilities")}
        />
      </section>

      {/* ACT 5 */}
      <section className="border-t border-slate-200 pt-7 space-y-4">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
            Act 5 · What Actually Fixes the Incentives
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            Paying people a dime beats asking politely, and new producer-fee laws price hard-to-sort plastics out of the bin
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            According to The Recycling Partnership, {trp.lost_at_household_pct}% of residential recyclables never even reach the bin. Put a deposit on a bottle and capture jumps from {nonDepositAvg}% to {policySummary.deposit_vs_non_deposit.on_deposit_avg_pct}% (averaging {tenCentExCtAvg.toFixed(1)}% across Oregon &amp; Michigan at 10 cents, or {tenCentAvg.toFixed(0)}% including Connecticut where doubling 5c to 10c in 2024 pushed reported returns from 44% to 92% with cross-border NY arbitrage). Meanwhile, {orPolicyCount} US states covering {policySummary.epr_legislation.epr_us_pop_share_pct}% of Americans ({anyPolicyPct}% combined with bottle bills) have enacted packaging EPR laws; {publishedScheduleCount} states (California Prelim, Colorado Final, Oregon Final, and Washington Early Startup) have published 2027 CAA fee schedules ({caaLineCount} categories), while Maine, Minnesota, and Maryland await final schedules.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>
                10-cent deposits average {tenCentExCtAvg.toFixed(1)}% ex-CT ({tenCentAvg.toFixed(0)}% all-in) vs {nonDepositAvg}% non-deposit
              </CardTitle>
              <CardDescription>
                2025 US beverage container return rates (CRI; *CT 92% includes cross-border 5c NY arbitrage)
              </CardDescription>
            </CardHeader>
            <CardContent>
              <EChart
                option={act5DepositOption}
                height={300}
                ariaLabel="2025 beverage container return rates by US bottle bill state"
              />
            </CardContent>
          </Card>
          <Card>
            <CardHeader className="space-y-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <CardTitle>{act5HeadlineBySchedule[act5Schedule].title}</CardTitle>
              </div>
              <CardDescription>{act5HeadlineBySchedule[act5Schedule].subtitle}</CardDescription>
              <Tabs
                value={act5Schedule}
                onValueChange={(v) =>
                  setAct5Schedule(
                    v as "california_2027" | "colorado_2027" | "oregon_2027" | "oregon_2027_base"
                  )
                }
              >
                <TabsList className="border-b-0">
                  <TabsTrigger value="california_2027">CA 2027</TabsTrigger>
                  <TabsTrigger value="colorado_2027">CO 2027</TabsTrigger>
                  <TabsTrigger value="oregon_2027">OR 2027</TabsTrigger>
                  <TabsTrigger value="oregon_2027_base">OR Base</TabsTrigger>
                </TabsList>
              </Tabs>
            </CardHeader>
            <CardContent>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead className="px-2">Material</TableHead>
                    <TableHead className="px-2 text-right">Fee/lb</TableHead>
                    <TableHead className="px-2 text-right">vs Scrap</TableHead>
                    <TableHead className="px-2 text-right">vs Carbon</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {activePolymerRows.map((row) => (
                    <TableRow key={row.polymer}>
                      <TableCell className="px-2 font-medium text-slate-900 whitespace-normal max-w-[140px]">
                        {row.polymer}
                        {row.polymer.includes("PLA") && row.epr_to_carbon_value_ratio !== null && (
                          <div className="text-[11px] text-amber-700 font-normal">
                            Blind spot: {row.epr_to_carbon_value_ratio.toFixed(2)}x mfg carbon value
                          </div>
                        )}
                      </TableCell>
                      <TableCell className="px-2 text-right font-mono-tabular">
                        {row.rate_usd_per_lb < 0
                          ? `-$${Math.abs(row.rate_usd_per_lb).toFixed(2)}`
                          : `$${row.rate_usd_per_lb.toFixed(2)}`}
                      </TableCell>
                      <TableCell className="px-2 text-right font-mono-tabular whitespace-normal">
                        {row.epr_to_bale_value_ratio !== null ? `${row.epr_to_bale_value_ratio.toFixed(1)}x` : "No scrap"}
                      </TableCell>
                      <TableCell
                        className={`px-2 text-right font-mono-tabular font-semibold ${
                          (row.epr_to_carbon_value_ratio ?? 0) >= 2.0 ? "text-amber-700" : "text-teal-700"
                        }`}
                      >
                        {row.epr_to_carbon_value_ratio !== null ? `${row.epr_to_carbon_value_ratio.toFixed(2)}x` : "No WARM"}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </CardContent>
          </Card>
        </div>

        <VerifyLink
          label={`Compare all 7 enacted EPR states & ${caaLineCount} published CAA categories (${activeResinSchedCount} active rate cards) in Brand EPR`}
          onClick={() => onNavigate("cpg-epr")}
        />
      </section>

      {/* CONCLUSION */}
      <section className="border-t border-slate-200 pt-7 space-y-5">
        <div className="space-y-1.5">
          <div className="text-xs font-medium uppercase tracking-wider text-teal-700">
            The Conclusion · What Changes the Equilibrium
          </div>
          <h2 className="text-lg font-semibold tracking-tight text-slate-900">
            Packaging waste is not a willpower problem. It is a pricing and infrastructure problem.
          </h2>
          <p className="text-sm text-slate-600 max-w-4xl leading-relaxed">
            Corrugated boxes reached 81% recycling not because households love cardboard, but because a uniform fiber spec meets profitable buyers and low sorting friction. Closing the plastic leak requires pricing end-of-life costs back onto packaging design and funding recovery infrastructure where consumers and sorting plants actually respond.
          </p>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-3 border-y border-slate-200 divide-y md:divide-y-0 md:divide-x divide-slate-200">
          <div className="py-4 md:pr-6 space-y-2">
            <div className="text-xs font-semibold uppercase tracking-wider text-slate-900">
              For Policymakers
            </div>
            <ul className="space-y-1.5 text-xs text-slate-600 leading-relaxed list-disc pl-4">
              <li>
                Pair 10-cent bottle deposits ({tenCentExCtAvg.toFixed(1)}% ex-CT vs {nonDepositAvg.toFixed(0)}% baseline) with producer-fee (EPR) laws, and harmonize deposit levels across state borders.
              </li>
              <li>
                Direct fees to collection and sorting rather than flat regulatory levies (Colorado puts 92c/$1 into operations vs California&apos;s 59c regulatory split), weight by carbon leverage (aluminum {aluLeverage?.carbon_to_mass_leverage?.toFixed(1) ?? "5.0"}x vs glass {glassLeverage?.carbon_to_mass_leverage?.toFixed(2) ?? "0.16"}x), and fix bio-polymer distortions (Oregon 2027 taxes PLA at {orPlaFinalRow?.epr_to_carbon_value_ratio ? orPlaFinalRow.epr_to_carbon_value_ratio.toFixed(2) : "1.40"}x mfg carbon cost net of reserves, {orPlaBaseRow?.epr_to_carbon_value_ratio ? orPlaBaseRow.epr_to_carbon_value_ratio.toFixed(2) : "2.57"}x pre-reserve).
              </li>
              <li>
                Keep legal liability on brand owners rather than converters, and require CPI-adjusted and absolute virgin plastic disclosures.
              </li>
            </ul>
          </div>

          <div className="py-4 md:px-6 space-y-2">
            <div className="text-xs font-semibold uppercase tracking-wider text-slate-900">
              For the Supply Chain
            </div>
            <ul className="space-y-1.5 text-xs text-slate-600 leading-relaxed list-disc pl-4">
              <li>
                Format choice now drives a {coRateSpread.toFixed(1)}x spread: in Colorado 2027, Target faces ${tgtPanel ? tgtPanel.co_2027_rate_per_lb.toFixed(2) : "0.61"}/lb vs Coca-Cola&apos;s ${koPanel ? koPanel.co_2027_rate_per_lb.toFixed(2) : "0.18"}/lb because of flexible films, while California&apos;s +$0.29/lb surcharge (+$0.001/component) puts every plastic at $0.39-$0.55/lb against $0.01-$0.025/lb plastic-free metal and fiber.
              </li>
              <li>
                Shift away from $0.41-$2.09/lb films and foam toward mono-material repulpable fiber, aluminum, or clear PET/HDPE rather than unrecyclable bio-polymers or mixed composites, after checking nesting cube density and freight break-even.
              </li>
              <li>
                Move sorting facilities onto producer-funded fee-for-service contracts instead of gambling on volatile scrap paper and resin prices.
              </li>
            </ul>
          </div>

          <div className="py-4 md:pl-6 space-y-2">
            <div className="text-xs font-semibold uppercase tracking-wider text-slate-900">
              For Consumers
            </div>
            <ul className="space-y-1.5 text-xs text-slate-600 leading-relaxed list-disc pl-4">
              <li>
                Individual willpower cannot fix missing economics: {trp.lost_at_household_pct}% of household recyclables never reach the bin when there is no financial deposit.
              </li>
              <li>
                Focus where physics pays off most: rinse and recycle aluminum cans ({aluLeverage?.carbon_to_mass_leverage?.toFixed(1) ?? "5.0"}x curbside carbon leverage per ton) and clean cardboard (81% recovery loop).
              </li>
              <li>
                Keep plastic bags and thin film out of curbside carts so sorting contamination stops consuming {mrfLatest.contamination_tax_pct.toFixed(0)}% of resale revenue.
              </li>
            </ul>
          </div>
        </div>

        <div className="rounded-md border border-slate-200/80 bg-slate-50/70 px-4 py-3 text-xs text-slate-600 leading-relaxed">
          <span className="font-semibold text-slate-900">Material reality check:</span>{" "}
          Not every green label clears real recovery infrastructure. Bio-polymers like PLA represent 0.001% of disclosed corporate plastic (119 t of 14.8M t in EMF 2026), lack US sorting pathways, and pay {orPlaFinalRow ? `$${orPlaFinalRow.rate_usd_per_lb.toFixed(2)}` : "$0.50"}/lb vs PET {orPetFinalRow ? `$${orPetFinalRow.rate_usd_per_lb.toFixed(2)}` : "$0.19"}/lb in Oregon 2027 ($0.37-$0.53/lb in California 2027), while fiber-plastic composites trigger California&apos;s +$0.29/lb plastic surcharge ($0.36/lb on aseptic/gable-top cartons vs $0.02/lb on uncoated molded fiber) and contaminate both hydropulping and remelting. Plastic-free uncoated molded fiber ($0.02/lb in CA 2027), corrugated ($0.02-$0.10/lb), aluminum (-$0.09 to $0.05/lb), and clear PET/HDPE are what actually clear existing recovery loops.
        </div>

        <StoryNext
          prompt="Test what a packaging company should actually switch on Monday: simulate freight cube density, EPR savings, and upload a custom BOM."
          targetLabel="Open TCO & BOM Calculator"
          targetView="tco-bom"
          onNavigate={(v) => onNavigate(v, "swap")}
        />
      </section>
    </div>
  );
}
