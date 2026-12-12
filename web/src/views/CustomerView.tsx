import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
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
import type { FinanceRow } from "@/lib/types";

interface CustomerViewProps {
  finance: FinanceRow[];
}

export function CustomerView({ finance }: CustomerViewProps) {
  const tiers = useMemo(() => ["All", ...Array.from(new Set(finance.map((r) => r.customer_tier))).sort()], [finance]);
  const regions = useMemo(() => ["All", ...Array.from(new Set(finance.map((r) => r.region))).sort()], [finance]);
  const [tier, setTier] = useState("All");
  const [region, setRegion] = useState("All");

  const filtered = useMemo(
    () =>
      finance.filter(
        (r) =>
          (tier === "All" || r.customer_tier === tier) &&
          (region === "All" || r.region === region)
      ),
    [finance, tier, region]
  );

  const bySegment = useMemo(() => {
    const map = new Map<string, { rev: number; profit: number; tx: number; sustSum: number; cnt: number }>();
    for (const r of filtered) {
      const cur = map.get(r.customer_segment) ?? { rev: 0, profit: 0, tx: 0, sustSum: 0, cnt: 0 };
      cur.rev += r.total_revenue;
      cur.profit += r.total_profit_margin;
      cur.tx += r.total_transactions;
      cur.sustSum += r.sustainable_product_rate_pct;
      cur.cnt += 1;
      map.set(r.customer_segment, cur);
    }
    return Array.from(map.entries())
      .map(([segment, v]) => ({
        segment,
        rev: v.rev,
        profit: v.profit,
        tx: v.tx,
        marginPct: v.rev > 0 ? (v.profit / v.rev) * 100 : 0,
        sustMixPct: v.sustSum / v.cnt,
      }))
      .sort((a, b) => b.rev - a.rev);
  }, [filtered]);

  const totalRev = bySegment.reduce((a, r) => a + r.rev, 0);
  const totalTx = bySegment.reduce((a, r) => a + r.tx, 0);
  const totalProfit = bySegment.reduce((a, r) => a + r.profit, 0);

  const segmentOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 52, right: 20, top: 44, bottom: 36 },
      xAxis: { type: "category", data: bySegment.map((s) => s.segment), axisLabel: { interval: 0 } },
      yAxis: { type: "value", axisLabel: { formatter: (v: number) => `$${(v / 1e6).toFixed(0)}M` } },
      series: [
        {
          name: "Revenue ($)",
          type: "bar",
          data: bySegment.map((s) => Math.round(s.rev)),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Net Profit ($)",
          type: "bar",
          data: bySegment.map((s) => Math.round(s.profit)),
          itemStyle: { color: "#0F766E", borderRadius: [2, 2, 0, 0] },
        },
      ],
    }),
    [bySegment]
  );

  return (
    <div className="space-y-5">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-slate-900">Customer Segments</h1>
          <p className="mt-0.5 text-xs text-slate-500">
            Segment contribution, margin realization, and sustainable SKU mix across buyer tiers.
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 w-full sm:w-96">
          <Select label="Customer Tier" value={tier} onValueChange={setTier} options={tiers.map((t) => ({ value: t, label: t }))} />
          <Select label="Region" value={region} onValueChange={setRegion} options={regions.map((r) => ({ value: r, label: r }))} />
        </div>
      </div>

      <MetricStrip
        items={[
          { label: "Segment Revenue", value: formatCompactCurrency(totalRev), detail: `${bySegment.length} active segments` },
          {
            label: "Segment Net Margin",
            value: formatPct(totalRev > 0 ? (totalProfit / totalRev) * 100 : 0),
            detail: `${formatCompactCurrency(totalProfit)} operating profit`,
            tone: "positive",
          },
          { label: "Transactions", value: formatCompactNumber(totalTx), detail: "Completed customer orders" },
        ]}
      />

      <Card>
        <CardHeader><CardTitle>Revenue &amp; Profit by Customer Segment</CardTitle></CardHeader>
        <CardContent><EChart option={segmentOption} height={310} ariaLabel="Segment revenue and profit comparison" /></CardContent>
      </Card>

      <Card>
        <CardHeader><CardTitle>Segment Profitability Table</CardTitle></CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Segment</TableHead>
                <TableHead className="text-right">Revenue</TableHead>
                <TableHead className="text-right">Profit</TableHead>
                <TableHead className="text-right">Net Margin</TableHead>
                <TableHead className="text-right">Sustainable SKU Mix</TableHead>
                <TableHead className="text-right">Transactions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {bySegment.map((row) => (
                <TableRow key={row.segment}>
                  <TableCell className="font-medium">{row.segment}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.rev)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.profit)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.marginPct)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.sustMixPct, 1)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactNumber(row.tx)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
