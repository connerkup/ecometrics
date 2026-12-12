import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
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
import type { FinanceRow } from "@/lib/types";

interface FinanceViewProps {
  finance: FinanceRow[];
}

export function FinanceView({ finance }: FinanceViewProps) {
  const regions = useMemo(() => ["All", ...Array.from(new Set(finance.map((r) => r.region))).sort()], [finance]);
  const lines = useMemo(() => ["All", ...Array.from(new Set(finance.map((r) => r.product_line))).sort()], [finance]);

  const [region, setRegion] = useState("All");
  const [productLine, setProductLine] = useState("All");

  const filtered = useMemo(
    () =>
      finance.filter(
        (r) =>
          (region === "All" || r.region === region) &&
          (productLine === "All" || r.product_line === productLine)
      ),
    [finance, region, productLine]
  );

  const kpis = useMemo(() => {
    const rev = filtered.reduce((a, r) => a + r.total_revenue, 0);
    const cogs = filtered.reduce((a, r) => a + r.total_cost_of_goods, 0);
    const profit = filtered.reduce((a, r) => a + r.total_profit_margin, 0);
    const tx = filtered.reduce((a, r) => a + r.total_transactions, 0);
    const grossMargin = rev > 0 ? ((rev - cogs) / rev) * 100 : 0;
    const netMargin = rev > 0 ? (profit / rev) * 100 : 0;
    return { rev, profit, grossMargin, netMargin, tx };
  }, [filtered]);

  const monthlyOption = useMemo(() => {
    const map = new Map<string, { rev: number; profit: number }>();
    for (const r of filtered) {
      const m = r.date.slice(0, 7);
      const cur = map.get(m) ?? { rev: 0, profit: 0 };
      cur.rev += r.total_revenue;
      cur.profit += r.total_profit_margin;
      map.set(m, cur);
    }
    const months = Array.from(map.keys()).sort();
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, textStyle: { fontSize: 11 } },
      grid: { left: 60, right: 54, top: 48, bottom: 30 },
      xAxis: { type: "category", data: months },
      yAxis: [
        { type: "value", name: "Revenue", axisLabel: { formatter: (v: number) => `$${(v / 1e6).toFixed(1)}M` } },
        { type: "value", name: "Margin (%)", axisLabel: { formatter: "{value}%" } },
      ],
      series: [
        {
          name: "Revenue",
          type: "bar",
          data: months.map((m) => Math.round(map.get(m)?.rev ?? 0)),
          itemStyle: { color: "#1D4ED8" },
        },
        {
          name: "Net Margin %",
          type: "line",
          yAxisIndex: 1,
          data: months.map((m) => {
            const v = map.get(m);
            return v && v.rev > 0 ? Number(((v.profit / v.rev) * 100).toFixed(2)) : 0;
          }),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [filtered]);

  const regionalOption = useMemo(() => {
    const map = new Map<string, number>();
    for (const r of filtered) {
      map.set(r.region, (map.get(r.region) ?? 0) + r.total_revenue);
    }
    const entries = Array.from(map.entries()).sort((a, b) => a[1] - b[1]);
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 120, right: 24, top: 16, bottom: 28 },
      xAxis: { type: "value", axisLabel: { formatter: (v: number) => `$${(v / 1e6).toFixed(0)}M` } },
      yAxis: { type: "category", data: entries.map((e) => e[0]) },
      series: [
        {
          type: "bar",
          data: entries.map((e) => Math.round(e[1])),
          itemStyle: { color: "#0F172A", borderRadius: [0, 3, 3, 0] },
        },
      ],
    };
  }, [filtered]);

  const byProductLine = useMemo(() => {
    const map = new Map<string, { rev: number; cogs: number; opex: number; profit: number }>();
    for (const r of filtered) {
      const cur = map.get(r.product_line) ?? { rev: 0, cogs: 0, opex: 0, profit: 0 };
      cur.rev += r.total_revenue;
      cur.cogs += r.total_cost_of_goods;
      cur.opex += r.total_operating_cost;
      cur.profit += r.total_profit_margin;
      map.set(r.product_line, cur);
    }
    return Array.from(map.entries()).map(([line, v]) => ({
      line,
      ...v,
      grossPct: v.rev > 0 ? ((v.rev - v.cogs) / v.rev) * 100 : 0,
      netPct: v.rev > 0 ? (v.profit / v.rev) * 100 : 0,
    }));
  }, [filtered]);

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900">Financial Performance</h1>
          <p className="mt-1 text-xs text-slate-600">
            Revenue velocity, COGS/OpEx ratios, and operating margin distribution across regions and packaging lines.
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 w-full sm:w-96">
          <Select label="Region" value={region} onValueChange={setRegion} options={regions.map((r) => ({ value: r, label: r }))} />
          <Select label="Product Line" value={productLine} onValueChange={setProductLine} options={lines.map((p) => ({ value: p, label: p }))} />
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard label="Total Revenue" value={formatCompactCurrency(kpis.rev)} delta={`${filtered.length} monthly slices`} />
        <KpiCard label="Operating Profit" value={formatCompactCurrency(kpis.profit)} delta="After COGS & OpEx" tone="positive" />
        <KpiCard label="Gross Margin" value={formatPct(kpis.grossMargin)} delta="Revenue minus COGS" />
        <KpiCard
          label="Net Operating Margin"
          value={formatPct(kpis.netMargin)}
          delta={`${formatCompactNumber(kpis.tx)} transactions`}
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader><CardTitle>Monthly Revenue & Margin Trend</CardTitle></CardHeader>
          <CardContent><EChart option={monthlyOption} height={310} ariaLabel="Monthly revenue and margin trend" /></CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle>Revenue by Geographic Region</CardTitle></CardHeader>
          <CardContent><EChart option={regionalOption} height={310} ariaLabel="Regional revenue bar chart" /></CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader><CardTitle>P&L Summary by Product Line</CardTitle></CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Product Line</TableHead>
                <TableHead className="text-right">Revenue</TableHead>
                <TableHead className="text-right">COGS</TableHead>
                <TableHead className="text-right">OpEx</TableHead>
                <TableHead className="text-right">Gross Margin</TableHead>
                <TableHead className="text-right">Net Margin</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {byProductLine.map((row) => (
                <TableRow key={row.line}>
                  <TableCell className="font-medium">{row.line}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.rev)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.cogs)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.opex)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.grossPct)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.netPct)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
