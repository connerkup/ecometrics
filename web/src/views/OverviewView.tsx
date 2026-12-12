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
import { calculatePortfolioEprExposure } from "@/lib/eprEconomics";
import { formatCompactCurrency, formatCompactNumber, formatPct } from "@/lib/format";
import type { EprConfig, EsgRow, FinanceRow, SupplyChainRow } from "@/lib/types";
import type { EprTabId } from "@/views/EprTcoView";

interface OverviewViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  supplyChain: SupplyChainRow[];
  eprConfig: EprConfig;
  onNavigate: (view: ViewId, eprTab?: EprTabId) => void;
}

const SHORT_NAMES: Record<string, string> = {
  "Plastic Containers": "Plastics",
  "Glass Bottles": "Glass",
  "Aluminum Cans": "Aluminum",
  "Paper Packaging": "Paper",
  "Biodegradable Packaging": "Biodeg.",
};

export function OverviewView({
  finance,
  esg,
  supplyChain,
  eprConfig,
  onNavigate,
}: OverviewViewProps) {
  const [jurisdiction, setJurisdiction] = useState("oregon_2026");
  const schedule = eprConfig.schedules[jurisdiction] ?? Object.values(eprConfig.schedules)[0];

  const exposure = useMemo(
    () => calculatePortfolioEprExposure(finance, esg, eprConfig, jurisdiction, true, undefined, 1.0),
    [finance, esg, eprConfig, jurisdiction]
  );

  const summary = useMemo(() => {
    const rev = exposure.reduce((s, r) => s + r.total_revenue, 0);
    const preProfit = exposure.reduce((s, r) => s + r.total_profit_margin, 0);
    const eprFee = exposure.reduce((s, r) => s + r.net_epr_fee_usd, 0);
    const postProfit = exposure.reduce((s, r) => s + r.post_epr_profit_usd, 0);
    const preMarginPct = rev > 0 ? (preProfit / rev) * 100 : 0;
    const postMarginPct = rev > 0 ? (postProfit / rev) * 100 : 0;
    const eprBps = rev > 0 ? (eprFee / rev) * 10000 : 0;
    const emissions = esg.reduce((s, r) => s + r.total_emissions_kg_co2, 0);
    const avgPcr =
      esg.length > 0 ? esg.reduce((s, r) => s + r.avg_recycled_material_pct, 0) / esg.length : 0;
    const onTimePct =
      supplyChain.length > 0
        ? (supplyChain.filter((r) => r.on_time_delivery).length / supplyChain.length) * 100
        : 0;
    const topRisk = [...exposure].sort(
      (a, b) => b.margin_compression_bps - a.margin_compression_bps
    )[0];

    return {
      rev,
      preMarginPct,
      postMarginPct,
      eprFee,
      eprBps,
      emissions,
      avgPcr,
      onTimePct,
      topRisk,
    };
  }, [exposure, esg, supplyChain]);

  const marginBarOption = useMemo(() => {
    const ordered = [...exposure].sort(
      (a, b) => b.margin_compression_bps - a.margin_compression_bps
    );
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 78, right: 20, top: 40, bottom: 26 },
      xAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      yAxis: {
        type: "category",
        inverse: true,
        data: ordered.map((r) => SHORT_NAMES[r.product_line] ?? r.product_line),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Pre-EPR Margin %",
          type: "bar",
          data: ordered.map((r) => Number(r.pre_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#CBD5E1", borderRadius: [0, 2, 2, 0] },
        },
        {
          name: "Post-EPR Margin %",
          type: "bar",
          data: ordered.map((r) => Number(r.post_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#0F766E", borderRadius: [0, 2, 2, 0] },
        },
      ],
    };
  }, [exposure]);

  const monthlyTrendOption = useMemo(() => {
    const map = new Map<string, { rev: number; co2: number }>();
    for (const r of finance) {
      const m = r.date.slice(0, 7);
      const cur = map.get(m) ?? { rev: 0, co2: 0 };
      cur.rev += r.total_revenue;
      map.set(m, cur);
    }
    for (const r of esg) {
      const m = r.date.slice(0, 7);
      const cur = map.get(m) ?? { rev: 0, co2: 0 };
      cur.co2 += r.total_emissions_kg_co2;
      map.set(m, cur);
    }
    const months = Array.from(map.keys()).sort();
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 56, top: 44, bottom: 26 },
      xAxis: { type: "category", data: months },
      yAxis: [
        {
          type: "value",
          name: "Revenue",
          nameGap: 12,
          nameTextStyle: { fontSize: 11 },
          axisLabel: { formatter: (v: number) => `$${(v / 1e6).toFixed(1)}M` },
        },
        {
          type: "value",
          name: "t CO2e",
          nameGap: 12,
          nameTextStyle: { fontSize: 11 },
          axisLabel: { formatter: (v: number) => `${v.toFixed(0)}t` },
        },
      ],
      series: [
        {
          name: "Revenue ($)",
          type: "bar",
          data: months.map((m) => Math.round(map.get(m)?.rev ?? 0)),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Emissions (t CO2e)",
          type: "line",
          yAxisIndex: 1,
          data: months.map((m) => Number(((map.get(m)?.co2 ?? 0) / 1000).toFixed(1))),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2 },
        },
      ],
    };
  }, [finance, esg]);

  const pcrByLine = useMemo(() => {
    const map = new Map<string, { sum: number; count: number }>();
    for (const r of esg) {
      const cur = map.get(r.product_line) ?? { sum: 0, count: 0 };
      cur.sum += r.avg_recycled_material_pct;
      cur.count += 1;
      map.set(r.product_line, cur);
    }
    return map;
  }, [esg]);

  return (
    <div className="space-y-5">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-slate-900">Overview</h1>
          <p className="mt-0.5 text-xs text-slate-500">
            Synthetic PackagingCo dbt/DuckDB warehouse with US statutory EPR schedules.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <div className="w-full sm:w-56">
            <Select
              aria-label="EPR schedule"
              value={jurisdiction}
              onValueChange={setJurisdiction}
              options={Object.values(eprConfig.schedules).map((s) => ({
                value: s.key,
                label: s.label,
              }))}
            />
          </div>
          <Button variant="outline" size="sm" onClick={() => onNavigate("epr", "exposure")}>
            EPR Simulator
          </Button>
        </div>
      </div>

      <MetricStrip
        items={[
          {
            label: "Revenue",
            value: formatCompactCurrency(summary.rev),
            detail: `${formatPct(summary.preMarginPct)} pre-EPR margin`,
          },
          {
            label: "Statutory EPR Exposure",
            value: formatCompactCurrency(summary.eprFee),
            detail: `-${summary.eprBps.toFixed(0)} bps (${schedule.label.split(" ")[0]})`,
            tone: "amber",
          },
          {
            label: "Post-EPR Net Margin",
            value: formatPct(summary.postMarginPct),
            detail: summary.topRisk
              ? `Worst line: ${summary.topRisk.product_line} (-${summary.topRisk.margin_compression_bps.toFixed(0)} bps)`
              : "No exposure rows",
            tone: "negative",
          },
          {
            label: "Production CO2e",
            value: formatCompactNumber(summary.emissions / 1000, " t"),
            detail: `${formatPct(summary.avgPcr, 1)} avg PCR · ${formatPct(summary.onTimePct, 1)} on-time`,
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>Pre- vs Post-EPR Net Margin</CardTitle>
            <CardDescription>
              Ranked by margin compression: {schedule.label}
            </CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={marginBarOption}
              height={310}
              ariaLabel="Pre vs Post EPR net margin horizontal bar chart"
            />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Monthly Revenue &amp; Emissions</CardTitle>
            <CardDescription>PackagingCo warehouse time series</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart
              option={monthlyTrendOption}
              height={310}
              ariaLabel="Monthly revenue vs CO2e chart"
            />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Product Line Summary</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Product Line</TableHead>
                <TableHead className="text-right">Revenue</TableHead>
                <TableHead className="text-right">Pre-EPR Margin</TableHead>
                <TableHead className="text-right">Net EPR Fee</TableHead>
                <TableHead className="text-right">Post-EPR Margin</TableHead>
                <TableHead className="text-right">Avg PCR %</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {exposure.map((row) => {
                const pcrEntry = pcrByLine.get(row.product_line);
                const avgPcr =
                  pcrEntry && pcrEntry.count > 0 ? pcrEntry.sum / pcrEntry.count : 0;
                return (
                  <TableRow key={row.product_line}>
                    <TableCell className="font-medium text-slate-900">
                      {row.product_line}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatCompactCurrency(row.total_revenue)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatPct(row.pre_epr_margin_pct)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatCompactCurrency(row.net_epr_fee_usd)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold">
                      {formatPct(row.post_epr_margin_pct)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatPct(avgPcr, 1)}
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
