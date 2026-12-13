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
};

const SHORT_CHAIN_LABELS: Record<string, string> = {
  "National Waste & Landfill Giants (WM, RSG, WCN)": "Landfill\nGiants",
  "Brand CPGs & Retailers": "Consumer\nBrands",
  "Packaging Converters": "Packaging\nMakers",
  "Northeast MRF & Collection Operator (CWST)": "NE Hauler\n& Sorting",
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
  epaFate,
  downstream,
  policy,
  composite,
  onNavigate,
}: OverviewViewProps) {
  const [act1Mode, setAct1Mode] = useState<"per-gdp" | "tons">("per-gdp");
  const [act2Deflator, setAct2Deflator] = useState<"cpiu" | "food">("food");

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
  const wasteGiantsMargin = ledger.value_chain_margins[0]?.median_op_margin_pct ?? 18.06;
  const converterMargin = ledger.value_chain_margins[3]?.median_op_margin_pct ?? 9.29;
  const tenCentAvg = policySummary.deposit_vs_non_deposit.ten_cent_states_avg_2025_pct ?? 83.0;
  const nonDepositAvg = policySummary.deposit_vs_non_deposit.non_deposit_avg_pct;

  // Act 1 Chart: Paper vs Plastic Landfilled (Normalized per $1B Real GDP OR Total Million Tons)
  const act1Option = useMemo(() => {
    const years = macro.yearly_series.map((r) => String(r.year));
    const isPerGdp = act1Mode === "per-gdp";
    const paperData = isPerGdp
      ? macro.yearly_series.map((r) => r.paper_lf_t_per_bn_gdp)
      : (paperFate?.by_year ?? []).map((r) => Number((r.landfilled_kt / 1000).toFixed(2)));
    const plasticData = isPerGdp
      ? macro.yearly_series.map((r) => r.plastic_lf_t_per_bn_gdp)
      : (plasticFate?.by_year ?? []).map((r) => Number((r.landfilled_kt / 1000).toFixed(2)));

    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 16, right: 16, top: 82, bottom: 26, containLabel: true },
      xAxis: { type: "category", data: years },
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
          smooth: true,
          data: paperData,
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
        {
          name: "Plastic Landfilled",
          type: "line",
          smooth: true,
          data: plasticData,
          itemStyle: { color: "#B45309" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [macro.yearly_series, paperFate, plasticFate, act1Mode]);

  // Act 2 Chart: Nominal vs Real (CPI-deflated) CPG Plastic Intensity Change
  const act2Option = useMemo(() => {
    const rows = [...cpgDecouple.cpi_deflated_cpg_panel].sort(
      (a, b) =>
        (act2Deflator === "food"
          ? b.real_food_kg_per_1k_chg_pct
          : b.real_cpiu_kg_per_1k_chg_pct) -
        (act2Deflator === "food"
          ? a.real_food_kg_per_1k_chg_pct
          : a.real_cpiu_kg_per_1k_chg_pct)
    );
    const realVals = rows.map((r) =>
      act2Deflator === "food" ? r.real_food_kg_per_1k_chg_pct : r.real_cpiu_kg_per_1k_chg_pct
    );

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
            act2Deflator === "food"
              ? "After Grocery Inflation (Teal=Cut, Amber=Rose)"
              : "After CPI Inflation (Teal=Cut, Amber=Rose)",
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

  // Act 3 Left: FY2025 SEC Operating Margin Stack Across Value Chain
  const act3MarginOption = useMemo(() => {
    const items = ledger.value_chain_margins;
    return {
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "shadow" },
        formatter: (params: Array<{ name: string; value: number }>) =>
          `${params[0]?.name}: ${params[0]?.value?.toFixed(1)}% operating margin`,
      },
      grid: { left: 16, right: 16, top: 20, bottom: 38, containLabel: true },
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
          name: "Median Operating Margin",
          type: "bar",
          barWidth: "48%",
          data: items.map((i, idx) => ({
            value: i.median_op_margin_pct,
            itemStyle: {
              color: idx === 0 ? "#0F766E" : idx === 1 ? "#B45309" : "#64748B",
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

  // Act 4 Left: Share of Landfill Weight vs Share of Lost Climate Benefit
  const act4LeverageOption = useMemo(() => {
    const streams = ratios.stream_carbon_leverage;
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
          name: "Share of Landfill Weight",
          type: "bar",
          data: streams.map((s) => s.landfill_mass_share_pct),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Share of Missed Carbon Savings",
          type: "bar",
          data: streams.map((s) => s.carbon_opp_share_pct),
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
        act2Deflator === "food"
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
  const anyPolicyPct = policySummary.epr_legislation.combined_drs_or_epr_us_pop_share_pct;

  const scheduleLabels = Object.values(resinRates.schedules).map((s) => s.label.split(" (")[0]);

  return (
    <div className="space-y-8 max-w-6xl">
      {/* Thesis Hero */}
      <header className="space-y-3">
        <div className="text-[11px] font-medium uppercase tracking-wider text-teal-700">
          Public Filings, EPA &amp; Market Audit ({emf.company_count} Brands · {sec.company_count + downstream.sec_waste_operators.company_count} SEC Filers · {epa.facility_count} Plants · 1,333 Landfills)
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
              detail: `$${nrel.estimated_lost_market_value_usd_billions.toFixed(1)}B/yr lost scrap value (NREL)`,
              tone: "amber",
            },
            {
              label: "Landfill Giant Profit Margin",
              value: `${wasteGiantsMargin.toFixed(1)}%`,
              detail: `Nearly 2x packaging makers (${converterMargin.toFixed(1)}%, SEC)`,
            },
            {
              label: "Bottle Return With 10c Deposit",
              value: `${tenCentAvg.toFixed(0)}%`,
              detail: `vs ${nonDepositAvg.toFixed(0)}% with no deposit (CRI)`,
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
            As the real US economy grew 473% from 1960 to 2018, total packaging buried in landfills actually peaked in 1980 and fell {Math.abs(totalFate?.summary.landfilled_vs_peak_pct ?? 29.6).toFixed(0)}%. For every new ton of paper and cardboard produced since 1980, recycling absorbed {paperCap?.incremental_capture_pct?.toFixed(0) ?? "172"}% of the growth and pulled 12.3M tons back out of landfills. For plastic, {plasticCap?.incremental_landfill_pct?.toFixed(0) ?? "61"}% of every new ton went straight into a dump.
          </p>
        </div>

        <Card>
          <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
            <div>
              <CardTitle>
                Since 1980, cardboard going to landfills per $1B of economic output fell 88% while plastic stayed flat
              </CardTitle>
              <CardDescription>
                US packaging landfilled (US EPA SMM 1960-2018 normalized by World Bank constant-2015 USD GDP; per-capita packaging peaked in 2000 at 538 lb)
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
            Removing merger distortions (Amcor acquiring Berry Global) leaves {brandOnly.company_count} consistent consumer brands that held total plastic flat ({brandOnly.weight_chg_pct.toFixed(1)}%) and quadrupled recycled content ({brandOnly.weighted_pcr_2018_pct.toFixed(1)}% to {brandOnly.weighted_pcr_2025_pct.toFixed(1)}%), cutting virgin plastic {Math.abs(brandOnly.virgin_chg_pct).toFixed(0)}%. But when companies report "plastic per dollar of revenue" during a 30% inflation wave, raising prices makes packaging look lighter on paper. Stripping out inflation flips {signedFlippedCount} of 8 major US brands from "improving" to "getting more plastic-intensive."
          </p>
        </div>

        <Card>
          <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
            <div>
              <CardTitle>
                In real dollars, Coca-Cola, Starbucks, and Target used more plastic per sale, not less
              </CardTitle>
              <CardDescription>
                % change in plastic weight per $1,000 revenue (SEC 10-K + EMF 2026) before vs after US BLS inflation adjustment
              </CardDescription>
            </div>
            <Tabs value={act2Deflator} onValueChange={(v) => setAct2Deflator(v as "food" | "cpiu")}>
              <TabsList className="border-b-0">
                <TabsTrigger value="food">Grocery Prices (+29.6%)</TabsTrigger>
                <TabsTrigger value="cpiu">Overall CPI (+25.9%)</TabsTrigger>
              </TabsList>
            </Tabs>
          </CardHeader>
          <CardContent>
            <EChart
              option={act2Option}
              height={320}
              ariaLabel="Nominal versus inflation-adjusted plastic intensity across 8 public CPG brands"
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
            In FY2025 SEC 10-K filings, national landfill operators (WM, Republic Services, Waste Connections) earned nearly double the operating margin of the factories that make bottles and boxes ({wasteGiantsMargin.toFixed(1)}% vs {converterMargin.toFixed(1)}%), and five times a Northeast recycling-heavy hauler (Casella at 3.5%). Permitted landfill airspace acts like a local tollbooth (gate fees rose 18% to $62-$84/ton), while sorting plants track volatile spot recovered paper (r = {mrfCorr.correlations.r_mrf_net_vs_wastepaper_wpu0912?.toFixed(2)}) and resin (r = {mrfCorr.correlations.r_mrf_net_vs_plastic_resin_wpu066?.toFixed(2)}), sinking to ${mrfLatest.with_residuals_usd_per_ton.toFixed(0)}/ton against ~$90 sorting costs in late 2025.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>Landfill giants out-earn every packaging maker and sorting plant</CardTitle>
              <CardDescription>FY2025 median GAAP operating profit margin across the chain (SEC 10-K)</CardDescription>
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
                Sorted bale resale fell from ${mrfPeak.with_residuals_usd_per_ton.toFixed(0)} to ${mrfLatest.with_residuals_usd_per_ton.toFixed(0)}/ton, leaving a $37/ton hole
              </CardTitle>
              <CardDescription>
                Northeast sorting plant (MRF) net bale revenue after contamination vs ~$90/ton sorting cost (NERC; trash drag reached {mrfLatest.contamination_tax_pct.toFixed(0)}% in Q4 2025)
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
            In a landfill, plastic sits nearly inert (0.02 tons CO2e per ton); the {ledger.downstream_landfills.ch4_co2e_mmt}M tons of US landfill methane come from rotting food and paper. Plastic&apos;s real carbon damage happens earlier inside {epa.facilities.filter((f) => f.sector_label === "Plastics Resin Mfg").length} chemical resin plants ({ledger.upstream_plants.resin_plants_fossil_mmt}M tons CO2, 39x downstream bottle/film factories) and as buried hydrocarbon energy. Meanwhile, because smelting new aluminum is so energy-intensive, recycling 1 million tons of landfilled aluminum saves almost as much carbon as recycling all 10 million tons of landfilled packaging plastic.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>Aluminum is 4% of landfill weight but 22% of missed carbon savings</CardTitle>
              <CardDescription>Share of 2018 EPA landfilled packaging tonnage vs uncaptured WARM v16 recycling savings</CardDescription>
            </CardHeader>
            <CardContent>
              <EChart
                option={act4LeverageOption}
                height={290}
                ariaLabel="Share of landfill weight versus share of missed climate savings by material"
              />
            </CardContent>
          </Card>
          <Card>
            <CardHeader>
              <CardTitle>Who holds the profits vs who holds the unpriced public bill?</CardTitle>
              <CardDescription>
                Using EPA&apos;s gas-specific methane cost ($2,000/t CH4) instead of naive CO2e avoids a {ledger.downstream_landfills.naive_overstatement_multiple}x overstatement
              </CardDescription>
            </CardHeader>
            <CardContent>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Layer in System</TableHead>
                    <TableHead className="text-right">Unpriced Annual Cost</TableHead>
                    <TableHead className="text-right">Sector Op. Profit</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">Upstream Packaging Plants</div>
                      <div className="text-[11px] text-slate-500">376 US sites · 52.2M t fossil CO2e @ $210/t</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.upstream_plants.climate_externality_2025_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      ${ledger.upstream_plants.converter_op_income_usd_b.toFixed(1)}B (148% hit)
                    </TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">US Municipal Landfills</div>
                      <div className="text-[11px] text-slate-500">1,333 sites · 3.2M t physical CH4 @ $2,000/t</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.downstream_landfills.gas_specific_externality_2025_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      ${ledger.downstream_landfills.big3_waste_op_income_usd_b.toFixed(1)}B (73% hit)
                    </TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell className="whitespace-normal">
                      <div className="font-medium text-slate-900">Landfilled US Plastic Stream</div>
                      <div className="text-[11px] text-slate-500">$7.2B lost scrap + $2.35B city gate fees</div>
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                      ${ledger.municipal_and_material_loss.combined_physical_loss_usd_b.toFixed(1)}B
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      $74.9B (10 SEC CPGs)
                    </TableCell>
                  </TableRow>
                </TableBody>
              </Table>
            </CardContent>
          </Card>
        </div>

        <VerifyLink
          label="Audit 376 US plants, 1,333 landfills & WARM carbon factors in Plants & Landfills"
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
            According to The Recycling Partnership, {trp.lost_at_household_pct}% of residential recyclables never even reach the bin. Put a deposit on a bottle and capture jumps from {nonDepositAvg}% to {policySummary.deposit_vs_non_deposit.on_deposit_avg_pct}% (averaging {tenCentAvg}% in 10-cent states; Connecticut jumped from 44% to 92% after doubling to 10 cents in 2024). Meanwhile, {orPolicyCount} US states covering {policySummary.epr_legislation.epr_us_pop_share_pct}% of Americans ({anyPolicyPct}% combined with bottle bills) have enacted packaging fee laws ({scheduleLabels.join(", ")}) that charge brands per pound based on real sorting costs.
          </p>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <Card>
            <CardHeader>
              <CardTitle>
                10-cent deposits average 83% bottle return vs 26% with no deposit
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
            <CardHeader>
              <CardTitle>
                Oregon 2026 fees wipe out cheap film economics (15x-34x scrap value)
              </CardTitle>
              <CardDescription>
                Comparing statutory producer fee vs scrap bale value and real cleanup + climate cost
              </CardDescription>
            </CardHeader>
            <CardContent>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead className="px-2">Material</TableHead>
                    <TableHead className="px-2 text-right">Fee/lb</TableHead>
                    <TableHead className="px-2 text-right">vs Scrap</TableHead>
                    <TableHead className="px-2 text-right">vs Cost</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {ratios.polymer_pigouvian_ratios.map((row) => (
                    <TableRow key={row.polymer}>
                      <TableCell className="px-2 font-medium text-slate-900 whitespace-normal max-w-[140px]">
                        {row.polymer}
                        {row.polymer.includes("PLA") && (
                          <div className="text-[11px] text-amber-700 font-normal">
                            Blind spot: taxed above cleanup cost
                          </div>
                        )}
                      </TableCell>
                      <TableCell className="px-2 text-right font-mono-tabular">
                        ${row.or_2026_rate_usd_per_lb.toFixed(2)}
                      </TableCell>
                      <TableCell className="px-2 text-right font-mono-tabular whitespace-normal">
                        {row.epr_to_bale_value_ratio ? `${row.epr_to_bale_value_ratio.toFixed(1)}x` : "No scrap"}
                      </TableCell>
                      <TableCell
                        className={`px-2 text-right font-mono-tabular font-semibold ${
                          row.pigouvian_internalization_ratio >= 2.5 ? "text-amber-700" : "text-teal-700"
                        }`}
                      >
                        {row.pigouvian_internalization_ratio.toFixed(2)}x
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </CardContent>
          </Card>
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
