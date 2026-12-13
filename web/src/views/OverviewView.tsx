import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { StoryNext } from "@/components/ui/story-next";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatCompactCurrency, formatCompactNumber, formatPct } from "@/lib/format";
import { calculateCpgEprExposure, computeEmfConsistentTrend } from "@/lib/realBenchmarks";
import type {
  EmfDataset,
  EpaDataset,
  ResinEprRatesConfig,
  SecDataset,
} from "@/lib/realTypes";
import type { TcoTabId } from "@/views/TcoBomView";

interface OverviewViewProps {
  emf: EmfDataset;
  sec: SecDataset;
  epa: EpaDataset;
  resinRates: ResinEprRatesConfig;
  onNavigate: (view: ViewId, tcoTab?: TcoTabId) => void;
}

const SHORT_CPG_NAMES: Record<string, string> = {
  KO: "Coca-Cola",
  PEP: "PepsiCo",
  WMT: "Walmart",
  CL: "Colgate",
  KDP: "Keurig",
  MDLZ: "Mondelez",
  SBUX: "Starbucks",
  TGT: "Target",
  MKC: "McCormick",
  COTY: "Coty",
};

export function OverviewView({
  emf,
  sec,
  epa,
  resinRates,
  onNavigate,
}: OverviewViewProps) {
  const [jurisdiction, setJurisdiction] = useState("oregon_2026");
  const schedule = resinRates.schedules[jurisdiction] ?? Object.values(resinRates.schedules)[0];

  const consistentTrend = useMemo(
    () => computeEmfConsistentTrend(emf.companies),
    [emf.companies]
  );

  const cpgExposure = useMemo(
    () =>
      calculateCpgEprExposure(
        emf.companies,
        sec.companies,
        resinRates,
        jurisdiction,
        30,
        true,
        true
      ),
    [emf.companies, sec.companies, resinRates, jurisdiction]
  );

  const summary = useMemo(() => {
    const totalEmfMt = emf.companies.reduce((a, c) => a + (c.latest_weight_mt || 0), 0);
    const secCpgRows = cpgExposure.filter(
      (r) => r.sec_cohort === "cpg" && r.operating_income_usd && r.operating_income_usd > 0
    );
    const secCpgFee = secCpgRows.reduce((a, r) => a + r.modeled_epr_fee_usd, 0);
    const topOpHit = [...secCpgRows]
      .filter((r) => r.epr_pct_of_op_income !== null)
      .sort((a, b) => (b.epr_pct_of_op_income ?? 0) - (a.epr_pct_of_op_income ?? 0));

    const converters = sec.companies.filter((c) => c.cohort === "converter");
    const convLatest = converters
      .map((c) => ({ company: c, annual: c.annuals[c.annuals.length - 1] }))
      .filter((x) => Boolean(x.annual));
    const convRev = convLatest.reduce((a, x) => a + (x.annual?.revenue_usd ?? 0), 0);
    const convMargins = convLatest
      .map((x) => x.annual?.operating_margin_pct)
      .filter((m): m is number => m !== null && m !== undefined)
      .sort((a, b) => a - b);
    const medianMargin =
      convMargins.length > 0 ? convMargins[Math.floor(convMargins.length / 2)] : 0;
    const topConv = [...convLatest].sort(
      (a, b) => (b.annual?.operating_margin_pct ?? -999) - (a.annual?.operating_margin_pct ?? -999)
    )[0];

    const epaFossilMt = epa.facilities.reduce((a, f) => a + f.fossil_co2e_mt, 0);
    const top20FossilMt = [...epa.facilities]
      .sort((a, b) => b.fossil_co2e_mt - a.fossil_co2e_mt)
      .slice(0, 20)
      .reduce((a, f) => a + f.fossil_co2e_mt, 0);
    const top20SharePct = epaFossilMt > 0 ? (top20FossilMt / epaFossilMt) * 100 : 0;

    return {
      totalEmfMt,
      secCpgFee,
      secCpgCount: secCpgRows.length,
      topOpHit,
      convRev,
      convCount: converters.length,
      medianMargin,
      topConv,
      epaFossilMt,
      top20SharePct,
    };
  }, [emf.companies, cpgExposure, sec.companies, epa.facilities]);

  const volumeParadoxOption = useMemo(() => {
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 12, right: 12, top: 56, bottom: 26, containLabel: true },
      xAxis: { type: "category", data: consistentTrend.years.map((y) => String(y.year)) },
      yAxis: [
        {
          type: "value",
          name: "Plastic MT",
          nameGap: 12,
          nameTextStyle: { fontSize: 10 },
          axisLabel: {
            formatter: (v: number) => (v === 0 ? "0" : `${(v / 1_000_000).toFixed(0)}M`),
          },
        },
        {
          type: "value",
          name: "PCR %",
          nameGap: 12,
          max: 25,
          nameTextStyle: { fontSize: 10 },
          axisLabel: { formatter: "{value}%" },
        },
      ],
      series: [
        {
          name: "Plastic Weight (MT)",
          type: "bar",
          data: consistentTrend.years.map((y) => y.totalWeightMt),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Weighted PCR %",
          type: "line",
          yAxisIndex: 1,
          data: consistentTrend.years.map((y) => y.weightedPcrPct),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [consistentTrend]);

  const cpgOpIncomeOption = useMemo(() => {
    const top = summary.topOpHit.slice(0, 8);
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 24, top: 14, bottom: 26, containLabel: true },
      xAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      yAxis: {
        type: "category",
        inverse: true,
        data: top.map((r) =>
          r.ticker ? `${r.ticker} · ${SHORT_CPG_NAMES[r.ticker] ?? r.company_name.split(" ")[0]}` : r.company_name
        ),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Modeled EPR % of Op. Income",
          type: "bar",
          data: top.map((r) => r.epr_pct_of_op_income ?? 0),
          itemStyle: { color: "#0F766E", borderRadius: [0, 2, 2, 0] },
        },
      ],
    };
  }, [summary.topOpHit]);

  const firstHit = summary.topOpHit[0];
  const secondHit = summary.topOpHit[1];
  const eprChartHeadline =
    firstHit && secondHit
      ? `${SHORT_CPG_NAMES[firstHit.ticker ?? ""] ?? firstHit.company_name} (${(firstHit.epr_pct_of_op_income ?? 0).toFixed(1)}%) and ${SHORT_CPG_NAMES[secondHit.ticker ?? ""] ?? secondHit.company_name} (${(secondHit.epr_pct_of_op_income ?? 0).toFixed(1)}%) face the steepest operating-income hit`
      : "SEC-Filing CPGs: Modeled EPR % of Op. Income";

  const chapterRows: Array<{
    chapter: string;
    finding: string;
    view: ViewId;
    tcoTab?: TcoTabId;
  }> = [
    {
      chapter: "1. CPG EPR Exposure",
      finding: `At 30% covered share (${schedule.label}), ${summary.secCpgCount} public CPGs face ${formatCompactCurrency(summary.secCpgFee)} in modeled dues; resin mix creates a 2x $/lb fee spread.`,
      view: "cpg-epr",
    },
    {
      chapter: "2. Converter Margins",
      finding: `Across ${summary.convCount} public packaging makers (${formatCompactCurrency(summary.convRev)} revenue), ${summary.topConv?.company.ticker ?? "SON"} leads at ${formatPct(summary.topConv?.annual?.operating_margin_pct ?? 0, 1)} vs ${formatPct(summary.medianMargin, 1)} median EBIT.`,
      view: "converters",
    },
    {
      chapter: "3. US Plant Emissions",
      finding: `${epa.facility_count} US plants emit ${formatCompactNumber(summary.epaFossilMt, " t")} fossil CO2e, with ${summary.top20SharePct.toFixed(1)}% concentrated in 20 sites and upstream resin exceeding converters 39x.`,
      view: "facilities",
    },
    {
      chapter: "4. Switch Economics",
      finding: "Cube density and haul distance frequently outweigh BOM unit price differences; simulate freight crossovers and test your own BOM CSV.",
      view: "tco-bom",
      tcoTab: "swap",
    },
  ];

  return (
    <div className="space-y-5">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-slate-900">Overview</h1>
          <p className="mt-0.5 text-xs text-slate-500 max-w-3xl">
            Across {consistentTrend.companyCount} consistent EMF reporters, recycled content rose from {consistentTrend.pcr2018.toFixed(1)}% to {consistentTrend.pcr2025.toFixed(1)}% since 2018 while plastic volume still grew {consistentTrend.weightChangePct >= 0 ? "+" : ""}{consistentTrend.weightChangePct.toFixed(1)}%, pushing US states toward statutory EPR.
          </p>
        </div>
        <div className="flex items-center gap-2 shrink-0">
          <div className="w-full sm:w-56">
            <Select
              aria-label="EPR schedule"
              value={jurisdiction}
              onValueChange={setJurisdiction}
              options={Object.values(resinRates.schedules).map((s) => ({
                value: s.key,
                label: s.label,
              }))}
            />
          </div>
          <Button variant="outline" size="sm" onClick={() => onNavigate("cpg-epr")}>
            CPG Benchmark
          </Button>
        </div>
      </div>

      <MetricStrip
        items={[
          {
            label: "Disclosed Plastic (EMF)",
            value: formatCompactNumber(summary.totalEmfMt, " t"),
            detail: `+${consistentTrend.weightChangePct.toFixed(1)}% since 2018 (n=${consistentTrend.companyCount} consistent)`,
          },
          {
            label: "Modeled CPG EPR Exposure",
            value: formatCompactCurrency(summary.secCpgFee),
            detail: `${summary.secCpgCount} SEC CPGs · 30% covered (${schedule.label.split(" ")[0]})`,
            tone: "amber",
          },
          {
            label: "Public Converters Revenue",
            value: formatCompactCurrency(summary.convRev),
            detail: `${summary.convCount} SEC 10-K issuers · ${formatPct(summary.medianMargin, 1)} median EBIT`,
          },
          {
            label: "US Facility Fossil CO2e",
            value: formatCompactNumber(summary.epaFossilMt, " t"),
            detail: `${summary.top20SharePct.toFixed(1)}% from top 20 of ${epa.facility_count} sites`,
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>
              Recycled content rose from {consistentTrend.pcr2018.toFixed(1)}% to {consistentTrend.pcr2025.toFixed(1)}%, yet plastic tonnage grew +{consistentTrend.weightChangePct.toFixed(1)}%
            </CardTitle>
            <CardDescription>
              Consistent 2018-2025 EMF Global Commitment cohort ({consistentTrend.companyCount} reporting companies)
            </CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={volumeParadoxOption}
              height={310}
              ariaLabel="2018 to 2025 consistent EMF plastic volume vs PCR percentage"
            />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>{eprChartHeadline}</CardTitle>
            <CardDescription>
              Modeled statutory EPR share of SEC 10-K operating income (30% covered share · {schedule.label})
            </CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={cpgOpIncomeOption}
              height={310}
              ariaLabel="Top SEC-filing CPGs modeled EPR share of operating income"
            />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Key Findings Across the Packaging Chain</CardTitle>
          <CardDescription>Four empirical questions traced across public disclosures</CardDescription>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Chapter</TableHead>
                <TableHead>What the Data Shows</TableHead>
                <TableHead className="text-right">Action</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {chapterRows.map((row) => (
                <TableRow key={row.chapter}>
                  <TableCell className="font-medium text-slate-900 whitespace-normal max-w-[180px]">
                    {row.chapter}
                  </TableCell>
                  <TableCell className="text-slate-600 whitespace-normal max-w-[680px]">
                    {row.finding}
                  </TableCell>
                  <TableCell className="text-right">
                    <Button
                      variant="ghost"
                      size="sm"
                      onClick={() => onNavigate(row.view, row.tcoTab)}
                    >
                      Explore
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <StoryNext
        prompt="Start with the payers: why equal tonnage produces a 2x statutory fee spread."
        targetLabel="CPG EPR Benchmark"
        targetView="cpg-epr"
        onNavigate={onNavigate}
      />
    </div>
  );
}
