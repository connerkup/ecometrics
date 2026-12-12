import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { KpiCard } from "@/components/ui/kpi-card";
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
import type { EsgRow, FinanceRow, SupplyChainRow } from "@/lib/types";

interface OverviewViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  supplyChain: SupplyChainRow[];
}

export function OverviewView({ finance, esg, supplyChain }: OverviewViewProps) {
  const productLines = useMemo(
    () => ["All", ...Array.from(new Set(finance.map((r) => r.product_line))).sort()],
    [finance]
  );
  const [selectedLine, setSelectedLine] = useState("All");

  const finFiltered = useMemo(
    () => finance.filter((r) => selectedLine === "All" || r.product_line === selectedLine),
    [finance, selectedLine]
  );
  const esgFiltered = useMemo(
    () => esg.filter((r) => selectedLine === "All" || r.product_line === selectedLine),
    [esg, selectedLine]
  );

  const kpis = useMemo(() => {
    const totalRev = finFiltered.reduce((a, r) => a + r.total_revenue, 0);
    const totalProfit = finFiltered.reduce((a, r) => a + r.total_profit_margin, 0);
    const totalEmissions = esgFiltered.reduce((a, r) => a + r.total_emissions_kg_co2, 0);
    const avgRecycled =
      esgFiltered.length > 0
        ? esgFiltered.reduce((a, r) => a + r.avg_recycled_material_pct, 0) / esgFiltered.length
        : 0;
    const onTimePct =
      supplyChain.length > 0
        ? (supplyChain.filter((r) => r.on_time_delivery).length / supplyChain.length) * 100
        : 0;
    const marginPct = totalRev > 0 ? (totalProfit / totalRev) * 100 : 0;
    return { totalRev, totalProfit, marginPct, totalEmissions, avgRecycled, onTimePct };
  }, [finFiltered, esgFiltered, supplyChain]);

  const monthlyTrendOption = useMemo(() => {
    const map = new Map<string, { rev: number; co2: number }>();
    for (const r of finFiltered) {
      const m = r.date.slice(0, 7);
      const cur = map.get(m) ?? { rev: 0, co2: 0 };
      cur.rev += r.total_revenue;
      map.set(m, cur);
    }
    for (const r of esgFiltered) {
      const m = r.date.slice(0, 7);
      const cur = map.get(m) ?? { rev: 0, co2: 0 };
      cur.co2 += r.total_emissions_kg_co2;
      map.set(m, cur);
    }
    const months = Array.from(map.keys()).sort();
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 62, right: 62, top: 52, bottom: 30 },
      xAxis: { type: "category", data: months },
      yAxis: [
        {
          type: "value",
          name: "Revenue",
          nameGap: 14,
          nameTextStyle: { fontSize: 11 },
          axisLabel: { formatter: (v: number) => `$${(v / 1e6).toFixed(1)}M` },
        },
        {
          type: "value",
          name: "t CO2e",
          nameGap: 14,
          nameTextStyle: { fontSize: 11 },
          axisLabel: { formatter: (v: number) => `${v.toFixed(0)}t` },
        },
      ],
      series: [
        {
          name: "Revenue ($)",
          type: "bar",
          data: months.map((m) => Math.round(map.get(m)?.rev ?? 0)),
          itemStyle: { color: "#1D4ED8", borderRadius: [3, 3, 0, 0] },
        },
        {
          name: "Emissions (t CO2e)",
          type: "line",
          yAxisIndex: 1,
          data: months.map((m) => Number(((map.get(m)?.co2 ?? 0) / 1000).toFixed(1))),
          itemStyle: { color: "#B45309" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [finFiltered, esgFiltered]);

  const lineScorecard = useMemo(() => {
    const map = new Map<
      string,
      { rev: number; profit: number; co2: number; pcrSum: number; esgCnt: number }
    >();
    for (const r of finance) {
      const cur = map.get(r.product_line) ?? { rev: 0, profit: 0, co2: 0, pcrSum: 0, esgCnt: 0 };
      cur.rev += r.total_revenue;
      cur.profit += r.total_profit_margin;
      map.set(r.product_line, cur);
    }
    for (const r of esg) {
      const cur = map.get(r.product_line) ?? { rev: 0, profit: 0, co2: 0, pcrSum: 0, esgCnt: 0 };
      cur.co2 += r.total_emissions_kg_co2;
      cur.pcrSum += r.avg_recycled_material_pct;
      cur.esgCnt += 1;
      map.set(r.product_line, cur);
    }
    return Array.from(map.entries()).map(([line, v]) => ({
      line,
      rev: v.rev,
      marginPct: v.rev > 0 ? (v.profit / v.rev) * 100 : 0,
      co2: v.co2,
      avgPcr: v.esgCnt > 0 ? v.pcrSum / v.esgCnt : 0,
    }));
  }, [finance, esg]);

  const scatterOption = useMemo(
    () => ({
      tooltip: {
        trigger: "item",
        formatter: (p: { name: string; value: [number, number, number] }) =>
          `${p.name}<br/>Margin: ${p.value[1]}%<br/>Avg PCR: ${p.value[0]}%`,
      },
      grid: { left: 54, right: 24, top: 34, bottom: 48 },
      xAxis: {
        type: "value",
        name: "Avg Recycled Content (%)",
        nameLocation: "middle",
        nameGap: 28,
        nameTextStyle: { fontSize: 11 },
        min: 0,
        max: 100,
      },
      yAxis: {
        type: "value",
        name: "Net Margin (%)",
        nameGap: 14,
        nameTextStyle: { fontSize: 11 },
        min: 0,
        max: 30,
      },
      series: [
        {
          type: "scatter",
          symbolSize: (val: number[]) => Math.max(14, Math.min(44, val[2] / 1_500_000)),
          data: lineScorecard.map((r) => ({
            name: r.line,
            value: [Number(r.avgPcr.toFixed(1)), Number(r.marginPct.toFixed(2)), r.rev],
          })),
          label: { show: true, position: "top", formatter: "{b}", fontSize: 10 },
          labelLayout: { moveOverlap: "shiftY" },
          itemStyle: { color: "#0F766E", opacity: 0.85 },
        },
      ],
    }),
    [lineScorecard]
  );

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900">Executive Overview</h1>
          <p className="mt-1 text-xs text-slate-600">
            Cross-functional snapshot tying revenue, margins, plant emissions, and supplier delivery across PackagingCo.
          </p>
        </div>
        <div className="w-full sm:w-64">
          <Select
            label="Filter Product Line"
            value={selectedLine}
            onValueChange={setSelectedLine}
            options={productLines.map((p) => ({ value: p, label: p }))}
          />
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard
          label="Total Revenue"
          value={formatCompactCurrency(kpis.totalRev)}
          delta={`${finFiltered.length} monthly slices`}
        />
        <KpiCard
          label="Net Operating Margin"
          value={formatPct(kpis.marginPct)}
          delta={`${formatCompactCurrency(kpis.totalProfit)} net profit`}
          tone="positive"
        />
        <KpiCard
          label="Total Production CO2e"
          value={formatCompactNumber(kpis.totalEmissions / 1000, " t")}
          delta={`Avg PCR ${kpis.avgRecycled.toFixed(1)}%`}
        />
        <KpiCard
          label="Supplier On-Time Rate"
          value={formatPct(kpis.onTimePct, 1)}
          delta={`${supplyChain.length} tracked POs`}
          tone="amber"
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader>
            <CardTitle>Monthly Revenue vs Production Emissions</CardTitle>
          </CardHeader>
          <CardContent>
            <EChart option={monthlyTrendOption} height={320} ariaLabel="Monthly revenue vs CO2e chart" />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Margin vs Recycled Content by Product Line</CardTitle>
            <CardDescription>Bubble size scaled by revenue</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={scatterOption} height={320} ariaLabel="Margin vs recycled content scatter chart" />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Cross-Functional Product Line Scorecard</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Product Line</TableHead>
                <TableHead className="text-right">Revenue</TableHead>
                <TableHead className="text-right">Net Margin</TableHead>
                <TableHead className="text-right">Avg PCR %</TableHead>
                <TableHead className="text-right">Emissions (t CO2e)</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {lineScorecard.map((row) => (
                <TableRow key={row.line}>
                  <TableCell className="font-medium">{row.line}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.rev)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.marginPct)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.avgPcr, 1)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactNumber(row.co2 / 1000, " t")}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
