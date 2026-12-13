import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatCompactCurrency, formatCompactNumber, formatPct } from "@/lib/format";
import { calculateCpgEprExposure } from "@/lib/realBenchmarks";
import type {
  EmfDataset,
  EpaDataset,
  ResinEprRatesConfig,
  SecDataset,
  SourcesCatalog,
} from "@/lib/realTypes";
import type { TcoTabId } from "@/views/TcoBomView";

interface OverviewViewProps {
  emf: EmfDataset;
  sec: SecDataset;
  epa: EpaDataset;
  resinRates: ResinEprRatesConfig;
  catalog: SourcesCatalog;
  onNavigate: (view: ViewId, tcoTab?: TcoTabId) => void;
}

export function OverviewView({
  emf,
  sec,
  epa,
  resinRates,
  catalog,
  onNavigate,
}: OverviewViewProps) {
  const [jurisdiction, setJurisdiction] = useState("oregon_2026");
  const schedule = resinRates.schedules[jurisdiction] ?? Object.values(resinRates.schedules)[0];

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

    const converters = sec.companies.filter((c) => c.cohort === "converter");
    const convLatest = converters
      .map((c) => c.annuals[c.annuals.length - 1])
      .filter((a) => Boolean(a));
    const convRev = convLatest.reduce((a, aRow) => a + (aRow.revenue_usd ?? 0), 0);
    const convMargins = convLatest
      .map((aRow) => aRow.operating_margin_pct)
      .filter((m): m is number => m !== null)
      .sort((a, b) => a - b);
    const medianMargin =
      convMargins.length > 0 ? convMargins[Math.floor(convMargins.length / 2)] : 0;

    const epaFossilMt = epa.facilities.reduce((a, f) => a + f.fossil_co2e_mt, 0);

    return {
      totalEmfMt,
      secCpgFee,
      secCpgCount: secCpgRows.length,
      convRev,
      convCount: converters.length,
      medianMargin,
      epaFossilMt,
      secCpgRows,
      converters,
    };
  }, [emf.companies, cpgExposure, sec.companies, epa.facilities]);

  const cpgOpIncomeOption = useMemo(() => {
    const shortCompany = (name: string) => {
      const cleaned = name.replace(/^The\s+/i, "").split(/[\s,]+/)[0];
      return cleaned.split("-")[0];
    };
    const top = [...summary.secCpgRows]
      .filter((r) => r.epr_pct_of_op_income !== null)
      .sort((a, b) => (b.epr_pct_of_op_income ?? 0) - (a.epr_pct_of_op_income ?? 0))
      .slice(0, 8);
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 24, top: 14, bottom: 26, containLabel: true },
      xAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      yAxis: {
        type: "category",
        inverse: true,
        data: top.map((r) => (r.ticker ? `${r.ticker} · ${shortCompany(r.company_name)}` : r.company_name)),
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
  }, [summary.secCpgRows]);

  const converterMarginOption = useMemo(() => {
    const rows = summary.converters
      .map((c) => {
        const lat = c.annuals[c.annuals.length - 1];
        return {
          label: `${c.ticker} (${c.substrate.split(" ")[0]})`,
          margin: lat?.operating_margin_pct ?? 0,
        };
      })
      .sort((a, b) => b.margin - a.margin);

    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 24, top: 14, bottom: 26, containLabel: true },
      xAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      yAxis: {
        type: "category",
        inverse: true,
        data: rows.map((r) => r.label),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "FY2025 Operating Margin %",
          type: "bar",
          data: rows.map((r) => ({
            value: Number(r.margin.toFixed(2)),
            itemStyle: {
              color: r.margin >= 0 ? "#334155" : "#DC2626",
              borderRadius: [0, 2, 2, 0],
            },
          })),
        },
      ],
    };
  }, [summary.converters]);

  return (
    <div className="space-y-5">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-slate-900">Overview</h1>
          <p className="mt-0.5 text-xs text-slate-500">
            Public corporate packaging disclosures (EMF 2026), SEC 10-K financials, and US EPA GHGRP facilities.
          </p>
        </div>
        <div className="flex items-center gap-2">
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
            detail: `${emf.company_count} reporting signatories`,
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
            detail: `${epa.facility_count} EPA GHGRP sites (${epa.latest_year})`,
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>SEC-Filing CPGs: Modeled EPR % of Op. Income</CardTitle>
            <CardDescription>
              30% covered share · {schedule.label}
            </CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={cpgOpIncomeOption}
              height={320}
              ariaLabel="Top SEC-filing CPGs modeled EPR share of operating income"
            />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Packaging Converters: Operating Margin (FY2025)</CardTitle>
            <CardDescription>Reported or derived GAAP EBIT margin across 12 public peers</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={converterMarginOption}
              height={320}
              ariaLabel="Public packaging converters FY2025 operating margin bar chart"
            />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex flex-row items-center justify-between gap-2">
          <div>
            <CardTitle>Real Dataset Coverage</CardTitle>
            <CardDescription>Verifiable public filings and environmental registries loaded client-side</CardDescription>
          </div>
          <Button variant="ghost" size="sm" onClick={() => onNavigate("sources")}>
            Inspect Schemas
          </Button>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Source</TableHead>
                <TableHead>Coverage Scope</TableHead>
                <TableHead className="text-right">Period</TableHead>
                <TableHead className="text-right">Records</TableHead>
                <TableHead className="text-right">Reference</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {catalog.sources.map((s) => (
                <TableRow key={s.id}>
                  <TableCell className="font-medium text-slate-900 whitespace-normal max-w-[240px]">
                    {s.name}
                  </TableCell>
                  <TableCell className="text-slate-600 whitespace-normal max-w-[420px]">
                    {s.scope}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">{s.period}</TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {s.record_count.toLocaleString()}
                  </TableCell>
                  <TableCell className="text-right">
                    <a
                      href={s.portal_url}
                      target="_blank"
                      rel="noreferrer"
                      className="text-xs font-medium text-teal-700 hover:underline"
                    >
                      Source
                    </a>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
