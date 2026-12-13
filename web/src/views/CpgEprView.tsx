import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { StoryNext } from "@/components/ui/story-next";
import { Switch } from "@/components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { formatCompactCurrency, formatCompactNumber, formatPct } from "@/lib/format";
import { calculateCpgEprExposure } from "@/lib/realBenchmarks";
import type {
  CaaEprSchedulesDataset,
  CompositeMetricsDataset,
  EmfDataset,
  ResinEprRatesConfig,
  SecDataset,
} from "@/lib/realTypes";

interface CpgEprViewProps {
  emf: EmfDataset;
  sec: SecDataset;
  resinRates: ResinEprRatesConfig;
  caaSchedules?: CaaEprSchedulesDataset;
  composite?: CompositeMetricsDataset;
  onNavigate?: (view: ViewId) => void;
}

const formatPerLb = (val: number) =>
  val < 0 ? `-$${Math.abs(val).toFixed(2)}` : `$${val.toFixed(2)}`;

export function CpgEprView({
  emf,
  sec,
  resinRates,
  caaSchedules,
  composite,
  onNavigate,
}: CpgEprViewProps) {
  const [jurisdiction, setJurisdiction] = useState("california_2027");
  const [coveredSharePct, setCoveredSharePct] = useState(30);
  const [useResinMix, setUseResinMix] = useState(true);
  const [applyEcoMod, setApplyEcoMod] = useState(true);
  const [cohortFilter, setCohortFilter] = useState<"sec-cpg" | "sec-all" | "all-emf">("sec-cpg");
  const [search, setSearch] = useState("");
  const [selectedCompany, setSelectedCompany] = useState("The Coca-Cola Company");

  const activeSchedule = resinRates.schedules[jurisdiction];

  const allExposure = useMemo(
    () =>
      calculateCpgEprExposure(
        emf.companies,
        sec.companies,
        resinRates,
        jurisdiction,
        coveredSharePct,
        applyEcoMod,
        useResinMix
      ),
    [emf.companies, sec.companies, resinRates, jurisdiction, coveredSharePct, applyEcoMod, useResinMix]
  );

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return allExposure.filter((r) => {
      if (cohortFilter === "sec-cpg" && r.sec_cohort !== "cpg") return false;
      if (cohortFilter === "sec-all" && !r.ticker) return false;
      if (!q) return true;
      return (
        r.company_name.toLowerCase().includes(q) ||
        (r.ticker ?? "").toLowerCase().includes(q) ||
        r.sector.toLowerCase().includes(q)
      );
    });
  }, [allExposure, cohortFilter, search]);

  const metrics = useMemo(() => {
    const coveredMt = filtered.reduce((a, r) => a + r.covered_weight_mt, 0);
    const totalFee = filtered.reduce((a, r) => a + r.modeled_epr_fee_usd, 0);
    const coveredLb = filtered.reduce((a, r) => a + r.covered_weight_lb, 0);
    const weightedRate = coveredLb > 0 ? totalFee / coveredLb : 0;
    const avgPcr =
      filtered.length > 0
        ? filtered.reduce((a, r) => a + r.latest_pcr_pct, 0) / filtered.length
        : 0;
    const minRateRow = [...filtered].sort((a, b) => a.effective_rate_per_lb - b.effective_rate_per_lb)[0];
    const maxRateRow = [...filtered].sort((a, b) => b.effective_rate_per_lb - a.effective_rate_per_lb)[0];
    return { coveredMt, totalFee, weightedRate, avgPcr, minRateRow, maxRateRow };
  }, [filtered]);

  const activeCompanyObj = useMemo(() => {
    return (
      emf.companies.find((c) => c.company_name === selectedCompany) ??
      emf.companies.find((c) => c.company_name === filtered[0]?.company_name) ??
      emf.companies[0]
    );
  }, [emf.companies, selectedCompany, filtered]);

  const barOption = useMemo(() => {
    const top = filtered.slice(0, 10);
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 20, top: 16, bottom: 26, containLabel: true },
      xAxis: {
        type: "value",
        splitNumber: 4,
        axisLabel: {
          hideOverlap: true,
          formatter: (v: number) => (v === 0 ? "$0" : `$${(v / 1_000_000).toFixed(0)}M`),
        },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: top.map((r) => (r.ticker ? `${r.ticker}` : r.company_name.slice(0, 16))),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Modeled EPR Fee ($)",
          type: "bar",
          data: top.map((r) => ({
            value: Math.round(r.modeled_epr_fee_usd),
            itemStyle: {
              color: r.company_name === activeCompanyObj?.company_name ? "#0F766E" : "#94A3B8",
              borderRadius: [0, 2, 2, 0],
            },
          })),
        },
      ],
    };
  }, [filtered, activeCompanyObj]);

  const historyOption = useMemo(() => {
    if (!activeCompanyObj) return {};
    const hist = activeCompanyObj.history;
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 48, top: 44, bottom: 26 },
      xAxis: { type: "category", data: hist.map((h) => String(h.year)) },
      yAxis: [
        {
          type: "value",
          name: "Weight (MT)",
          nameTextStyle: { fontSize: 10 },
          axisLabel: {
            formatter: (v: number) =>
              v === 0
                ? "0"
                : v >= 1_000_000
                  ? `${(v / 1_000_000).toFixed(1)}M`
                  : `${(v / 1000).toFixed(0)}k`,
          },
        },
        {
          type: "value",
          name: "PCR %",
          max: 100,
          nameTextStyle: { fontSize: 10 },
          axisLabel: { formatter: "{value}%" },
        },
      ],
      series: [
        {
          name: "Plastic Weight (MT)",
          type: "bar",
          data: hist.map((h) => h.weight_mt),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "PCR Content (%)",
          type: "line",
          yAxisIndex: 1,
          data: hist.map((h) => h.pcr_pct),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2 },
        },
      ],
    };
  }, [activeCompanyObj]);

  const selectableNames = useMemo(
    () => (filtered.length > 0 ? filtered : allExposure).slice(0, 40).map((r) => r.company_name),
    [filtered, allExposure]
  );

  const leftHeadline = useMemo(() => {
    const leader = filtered[0];
    if (!leader) return "Modeled Annual EPR Fee Ranking";
    if (filtered.length === 1 || !metrics.minRateRow || !metrics.maxRateRow) {
      return `${leader.company_name}: ${formatCompactCurrency(leader.modeled_epr_fee_usd)} modeled fee ($${leader.effective_rate_per_lb.toFixed(3)}/lb)`;
    }
    const spreadRatio =
      metrics.minRateRow.effective_rate_per_lb > 0
        ? metrics.maxRateRow.effective_rate_per_lb / metrics.minRateRow.effective_rate_per_lb
        : 1;
    return `${leader.company_name.replace(/^The\s+/i, "")} (${formatCompactCurrency(leader.modeled_epr_fee_usd)}) leads exposure; $/lb spans ${spreadRatio.toFixed(1)}x ($${metrics.minRateRow.effective_rate_per_lb.toFixed(2)}-$${metrics.maxRateRow.effective_rate_per_lb.toFixed(2)})`;
  }, [filtered, metrics.minRateRow, metrics.maxRateRow]);

  const rightHeadline = useMemo(() => {
    if (!activeCompanyObj) return "Plastic Weight & PCR Trajectory";
    const firstWithWeight = activeCompanyObj.history.find((h) => h.weight_mt && h.weight_mt > 0);
    const lastWithWeight = [...activeCompanyObj.history]
      .reverse()
      .find((h) => h.weight_mt && h.weight_mt > 0);
    if (firstWithWeight && lastWithWeight && firstWithWeight.year < lastWithWeight.year) {
      const pct =
        ((lastWithWeight.weight_mt! - firstWithWeight.weight_mt!) / firstWithWeight.weight_mt!) * 100;
      const sign = pct >= 0 ? "+" : "";
      return `${activeCompanyObj.company_name}: tonnage ${sign}${pct.toFixed(1)}% (${firstWithWeight.year}-${lastWithWeight.year}) as PCR hit ${activeCompanyObj.latest_pcr_pct.toFixed(1)}%`;
    }
    return `${activeCompanyObj.company_name}: ${formatCompactNumber(activeCompanyObj.latest_weight_mt, " t")} at ${activeCompanyObj.latest_pcr_pct.toFixed(1)}% PCR (${activeCompanyObj.latest_year})`;
  }, [activeCompanyObj]);

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">CPG EPR Benchmark</h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Tonnage alone misleads: resin mix creates a 2x spread in $/lb statutory fees, while operating margin decides who feels the squeeze.
        </p>
      </div>

      <div className="pb-4 border-b border-slate-200 space-y-2">
        <div className="grid grid-cols-1 md:grid-cols-12 gap-4 items-end">
          <div className="md:col-span-3">
            <Select
              label="Statutory EPR Schedule"
              value={jurisdiction}
              onValueChange={setJurisdiction}
              options={Object.values(resinRates.schedules).map((s) => ({
                value: s.key,
                label: s.label,
              }))}
            />
          </div>
          <div className="md:col-span-3">
            <Select
              label="Company Cohort"
              value={cohortFilter}
              onValueChange={(v) => setCohortFilter(v as "sec-cpg" | "sec-all" | "all-emf")}
              options={[
                { value: "sec-cpg", label: "SEC-Matched Public CPGs" },
                { value: "sec-all", label: "All SEC-Matched (CPGs + Converters)" },
                { value: "all-emf", label: `All EMF 2026 Signatories (${emf.company_count})` },
              ]}
            />
          </div>
          <div className="md:col-span-3 space-y-1">
            <div className="flex justify-between text-xs text-slate-600">
              <span>Modeled US / Covered Share</span>
              <span className="font-mono-tabular text-slate-900">{coveredSharePct}%</span>
            </div>
            <Slider
              aria-label="Modeled Covered Share Percentage"
              min={5}
              max={100}
              step={5}
              value={[coveredSharePct]}
              onValueChange={([v]) => setCoveredSharePct(v)}
            />
          </div>
          <div className="md:col-span-3 flex items-center justify-between gap-4 pb-1">
            <label className="flex items-center gap-2 text-xs text-slate-700 cursor-pointer">
              <span>Resin Mix</span>
              <Switch checked={useResinMix} onCheckedChange={setUseResinMix} />
            </label>
            <label className="flex items-center gap-2 text-xs text-slate-700 cursor-pointer">
              <span>Eco-Mod</span>
              <Switch checked={applyEcoMod} onCheckedChange={setApplyEcoMod} />
            </label>
          </div>
        </div>
        {activeSchedule?.notes && (
          <p className="text-[11px] text-slate-500">
            <span className="font-medium text-slate-700">{activeSchedule.label}:</span>{" "}
            {activeSchedule.notes} Applied uniformly across the editable {coveredSharePct}% covered share placeholder (active EPR states represent 21.2% of US population; brand sales shares vary). SEC 10-K revenue &amp; EBIT match each company&apos;s exact EMF reporting year (with latest FY fallback where unavailable).
          </p>
        )}
      </div>

      <MetricStrip
        items={[
          {
            label: "Covered Plastic Volume",
            value: formatCompactNumber(metrics.coveredMt, " t"),
            detail: `${filtered.length} companies at ${coveredSharePct}% global share`,
          },
          {
            label: "Modeled Annual EPR Fee",
            value: formatCompactCurrency(metrics.totalFee),
            detail: useResinMix ? "17-resin tier weighting where disclosed" : "Uniform blended plastic rate",
            tone: "amber",
          },
          {
            label: "Weighted Effective Rate",
            value: `$${metrics.weightedRate.toFixed(3)} / lb`,
            detail: applyEcoMod ? "After PCR & D4R eco-modulation" : "Unmodulated base fees",
          },
          {
            label: "Avg Disclosed PCR %",
            value: formatPct(metrics.avgPcr, 1),
            detail: "Latest EMF reported mean",
            tone: "positive",
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>{leftHeadline}</CardTitle>
            <CardDescription>Click any table row below to inspect its 2018-2025 trajectory</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={barOption} height={310} ariaLabel="CPG modeled annual EPR fee ranking chart" />
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
            <div>
              <CardTitle>{rightHeadline}</CardTitle>
              <CardDescription>
                {activeCompanyObj?.portfolio_disclosed && activeCompanyObj.resin_mix
                  ? `PET Bottles ${activeCompanyObj.resin_mix.pet_bottles_pct.toFixed(1)}% · Rigid HDPE/PP ${activeCompanyObj.resin_mix.rigid_hdpe_pp_pct.toFixed(1)}% · Flex ${activeCompanyObj.resin_mix.flexible_film_pct.toFixed(1)}%`
                  : "17-resin breakdown not publicly disaggregated"}
              </CardDescription>
            </div>
            <div className="w-full sm:w-52">
              <Select
                aria-label="Inspect company history"
                value={activeCompanyObj?.company_name ?? ""}
                onValueChange={setSelectedCompany}
                options={selectableNames.map((n) => ({ value: n, label: n }))}
              />
            </div>
          </CardHeader>
          <CardContent>
            <EChart option={historyOption} height={310} ariaLabel="Selected company 2018 to 2025 plastic weight and PCR chart" />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <CardTitle>Company EPR &amp; Portfolio Table</CardTitle>
            <CardDescription>Click a row to load its 2018-2025 EMF trajectory; non-2025 weights show exact reporting year</CardDescription>
          </div>
          <div className="w-full sm:w-64">
            <Input
              aria-label="Search CPG companies"
              placeholder="Filter company, ticker, sector..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Company</TableHead>
                <TableHead className="text-right">Latest Plastic</TableHead>
                <TableHead className="text-right">PCR %</TableHead>
                <TableHead>Fee Basis</TableHead>
                <TableHead className="text-right">Eff. $/lb</TableHead>
                <TableHead className="text-right">Modeled Fee</TableHead>
                <TableHead className="text-right">10-K Rev</TableHead>
                <TableHead className="text-right">EPR % OpInc</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {filtered.slice(0, 40).map((row) => {
                const isSelected = row.company_name === activeCompanyObj?.company_name;
                return (
                  <TableRow
                    key={row.company_name}
                    onClick={() => setSelectedCompany(row.company_name)}
                    className={isSelected ? "bg-teal-50/50 cursor-pointer" : "cursor-pointer"}
                  >
                    <TableCell className="font-medium text-slate-900">
                      {row.company_name}
                      {row.ticker && (
                        <span className="ml-1.5 font-mono-tabular text-[11px] text-slate-500">
                          ({row.ticker})
                        </span>
                      )}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatCompactNumber(row.total_weight_mt, " t")}
                      {row.latest_year < 2025 && (
                        <span className="ml-1 text-[11px] text-slate-400">
                          ({row.latest_year})
                        </span>
                      )}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatPct(row.latest_pcr_pct, 1)}
                    </TableCell>
                    <TableCell className="text-xs text-slate-600">{row.method}</TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      ${row.effective_rate_per_lb.toFixed(3)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold">
                      {formatCompactCurrency(row.modeled_epr_fee_usd)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {row.revenue_usd ? formatCompactCurrency(row.revenue_usd) : "-"}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {row.epr_pct_of_op_income !== null
                        ? `${row.epr_pct_of_op_income.toFixed(2)}%`
                        : "-"}
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {composite && (
        <Card>
          <CardHeader>
            <CardTitle>Inflation-Adjusted Plastic Intensity Audit (BLS Sector CPI &amp; CPI-U)</CardTitle>
            <CardDescription>
              Deflating SEC 10-K revenues from nominal dollars using matched BLS category indices exposes where price hikes masked plastic growth
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Ticker</TableHead>
                  <TableHead>Window</TableHead>
                  <TableHead>Matched Index</TableHead>
                  <TableHead className="text-right">Nom. Rev Chg</TableHead>
                  <TableHead className="text-right">Real Sect. Rev</TableHead>
                  <TableHead className="text-right">Plastic Wt Chg</TableHead>
                  <TableHead className="text-right">Nom. kg/$1k</TableHead>
                  <TableHead className="text-right">Real Sect. kg/$1k</TableHead>
                  <TableHead className="text-right">Virgin t / $1M EBIT</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {composite.cpg_real_decoupling.cpi_deflated_cpg_panel.map((r) => {
                  const realRev = r.real_sector_rev_chg_pct ?? r.real_food_rev_chg_pct;
                  const realKg = r.real_sector_kg_per_1k_chg_pct ?? r.real_food_kg_per_1k_chg_pct;
                  const flipped = r.decoupling_sign_flipped_by_sector_cpi ?? r.decoupling_sign_flipped_by_food_cpi;
                  return (
                    <TableRow key={r.ticker}>
                      <TableCell className="font-mono-tabular font-semibold text-slate-900">
                        {r.ticker}
                      </TableCell>
                      <TableCell className="font-mono-tabular text-xs text-slate-600">
                        {r.start_year}-{r.end_year}
                      </TableCell>
                      <TableCell className="text-xs text-slate-600">
                        {r.sector_cpi_label ?? "Food at Home"}
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {r.nominal_rev_chg_pct >= 0 ? "+" : ""}
                        {r.nominal_rev_chg_pct.toFixed(1)}%
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {realRev >= 0 ? "+" : ""}
                        {realRev.toFixed(1)}%
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {r.plastic_wt_chg_pct >= 0 ? "+" : ""}
                        {r.plastic_wt_chg_pct.toFixed(1)}%
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular text-slate-600">
                        {r.nominal_kg_per_1k_chg_pct >= 0 ? "+" : ""}
                        {r.nominal_kg_per_1k_chg_pct.toFixed(1)}%
                      </TableCell>
                      <TableCell
                        className={`text-right font-mono-tabular font-semibold ${
                          realKg > 0 ? "text-amber-700" : "text-teal-700"
                        }`}
                      >
                        {realKg >= 0 ? "+" : ""}
                        {realKg.toFixed(1)}%
                        {flipped ? " (flipped)" : ""}
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {r.latest_virgin_t_per_1m_op_inc !== null
                          ? r.latest_virgin_t_per_1m_op_inc.toFixed(1)
                          : "-"}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}

      {caaSchedules && (
        <Card>
          <CardHeader>
            <CardTitle>Published US EPR State Fee Schedules (All 7 Enacted States)</CardTitle>
            <CardDescription>
              Direct comparison of {caaSchedules.total_published_line_items} official Circular Action Alliance 2027 line items across CA, CO, OR, and WA plus status for ME, MN, and MD
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Tabs defaultValue="matrix">
              <TabsList>
                <TabsTrigger value="matrix">Cross-State Rate Matrix (11 Formats)</TabsTrigger>
                <TabsTrigger value="states">7-State Status &amp; Official PDFs</TabsTrigger>
                <TabsTrigger value="ca-component">CA Component Fee ($0.001/unit)</TabsTrigger>
              </TabsList>
              <TabsContent value="matrix" className="pt-3">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Packaging Format</TableHead>
                      <TableHead className="text-right">CA Base</TableHead>
                      <TableHead className="text-right">CA All-In</TableHead>
                      <TableHead className="text-right">CO 2027</TableHead>
                      <TableHead className="text-right">OR Base</TableHead>
                      <TableHead className="text-right">OR Final</TableHead>
                      <TableHead className="text-right">WA Early</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {caaSchedules.cross_state_canonical_formats.map((row) => (
                      <TableRow key={row.format}>
                        <TableCell className="whitespace-normal">
                          <div className="font-medium text-slate-900">{row.format}</div>
                          <div className="text-[11px] text-slate-500">{row.archetype_note}</div>
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular text-slate-600">
                          {formatPerLb(row.ca_2027_base)}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular font-medium">
                          {formatPerLb(row.ca_2027_all_in)}
                        </TableCell>
                        <TableCell
                          className={`text-right font-mono-tabular font-semibold ${
                            row.co_2027_final >= 1.0 ? "text-amber-700" : ""
                          }`}
                        >
                          {formatPerLb(row.co_2027_final)}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular text-slate-600">
                          {formatPerLb(row.or_2027_base)}
                        </TableCell>
                        <TableCell
                          className={`text-right font-mono-tabular font-semibold ${
                            row.or_2027_final <= 0 ? "text-teal-700" : ""
                          }`}
                        >
                          {formatPerLb(row.or_2027_final)}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular text-slate-500">
                          ${row.wa_2027_early.toFixed(3)}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
                <p className="mt-2.5 text-[11px] text-slate-500">
                  California All-In adds $0.03/lb Reuse + $0.26/lb PPMF weight fees on plastic components only (excludes $0.001/component fee). Oregon Final reflects ~$80M in returned program reserves, producing negative net credits on Aluminum (-$0.09/lb) and Clear HDPE (-$0.04/lb).
                </p>
              </TabsContent>
              <TabsContent value="states" className="pt-3">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>State</TableHead>
                      <TableHead>Statute / PRO</TableHead>
                      <TableHead>2027 Schedule</TableHead>
                      <TableHead className="text-right">Categories</TableHead>
                      <TableHead>Fee / Dollar Split Summary</TableHead>
                      <TableHead className="text-right">Official Source</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {caaSchedules.enacted_states.map((st) => (
                      <TableRow key={st.state_abbr}>
                        <TableCell className="font-medium text-slate-900">
                          {st.state_name} ({st.state_abbr})
                        </TableCell>
                        <TableCell className="text-xs text-slate-600 whitespace-normal">
                          <div className="font-mono-tabular text-slate-900">
                            {st.statute} ({st.enacted_year})
                          </div>
                          <div>{st.pro}</div>
                        </TableCell>
                        <TableCell className="text-xs whitespace-normal">
                          <div
                            className={`font-medium ${
                              st.schedule_status === "not_published"
                                ? "text-slate-500"
                                : "text-teal-700"
                            }`}
                          >
                            {st.schedule_label}
                          </div>
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular">
                          {st.category_count > 0 ? st.category_count : "-"}
                        </TableCell>
                        <TableCell className="text-xs text-slate-600 whitespace-normal max-w-[320px]">
                          {st.dollar_allocation_summary}
                        </TableCell>
                        <TableCell className="text-right text-xs">
                          {st.pdf_url ? (
                            <a
                              href={st.pdf_url}
                              target="_blank"
                              rel="noreferrer"
                              className="font-medium text-teal-700 hover:underline"
                            >
                              CAA PDF
                            </a>
                          ) : (
                            <a
                              href={st.portal_url}
                              target="_blank"
                              rel="noreferrer"
                              className="text-slate-500 hover:underline"
                            >
                              Program Page
                            </a>
                          )}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </TabsContent>
              <TabsContent value="ca-component" className="pt-3">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Packaging Archetype</TableHead>
                      <TableHead className="text-right">Unit Mass</TableHead>
                      <TableHead className="text-right">Units / lb</TableHead>
                      <TableHead className="text-right">Component Fee</TableHead>
                      <TableHead className="text-right">Effective Weight Adder</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {(caaSchedules.california_component_fee_sensitivity ?? []).map((row) => (
                      <TableRow key={row.archetype}>
                        <TableCell className="font-medium text-slate-900">{row.archetype}</TableCell>
                        <TableCell className="text-right font-mono-tabular">{row.unit_mass_g.toFixed(0)} g</TableCell>
                        <TableCell className="text-right font-mono-tabular">{row.units_per_lb.toFixed(2)}</TableCell>
                        <TableCell className="text-right font-mono-tabular">${row.component_fee_usd_per_unit.toFixed(3)}/unit</TableCell>
                        <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">+${row.effective_adder_usd_per_lb.toFixed(4)}/lb</TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
                <p className="mt-2.5 text-[11px] text-slate-500">
                  California SB 54 imposes $0.001 per plastic component on top of weight-based PPMF &amp; base dues, disproportionately penalizing lightweight sachets (+$0.091/lb at 5g) relative to heavy rigid crates (+$0.001/lb at 380g).
                </p>
              </TabsContent>
            </Tabs>
          </CardContent>
        </Card>
      )}

      {onNavigate && (
        <StoryNext
          prompt="Next: Which packaging makers and landfill operators earn the margins downstream?"
          targetLabel="Converters & Waste"
          targetView="converters"
          onNavigate={onNavigate}
        />
      )}
    </div>
  );
}
