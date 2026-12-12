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
import type { SupplyChainRow } from "@/lib/types";

interface SupplyChainViewProps {
  supplyChain: SupplyChainRow[];
}

const DELIVERY_STATUS_ORDER: Array<{ label: string; color: string }> = [
  { label: "On Time", color: "#0F766E" },
  { label: "Slightly Late", color: "#D97706" },
  { label: "Late", color: "#B91C1C" },
  { label: "Very Late", color: "#7F1D1D" },
];

export function SupplyChainView({ supplyChain }: SupplyChainViewProps) {
  const suppliers = useMemo(
    () => ["All", ...Array.from(new Set(supplyChain.map((r) => r.supplier))).sort()],
    [supplyChain]
  );
  const [supplier, setSupplier] = useState("All");

  const filtered = useMemo(
    () => supplyChain.filter((r) => supplier === "All" || r.supplier === supplier),
    [supplyChain, supplier]
  );

  const kpis = useMemo(() => {
    const orders = filtered.length;
    const spend = filtered.reduce((a, r) => a + r.order_value, 0);
    const onTimeRate =
      orders > 0 ? (filtered.filter((r) => r.on_time_delivery).length / orders) * 100 : 0;
    const defectRate =
      orders > 0 ? filtered.reduce((a, r) => a + r.defect_rate_pct, 0) / orders : 0;
    return { orders, spend, onTimeRate, defectRate };
  }, [filtered]);

  const supplierSummary = useMemo(() => {
    const map = new Map<
      string,
      { orders: number; spend: number; onTime: number; defectSum: number; sustSum: number; varSum: number }
    >();
    for (const r of filtered) {
      const cur = map.get(r.supplier) ?? {
        orders: 0,
        spend: 0,
        onTime: 0,
        defectSum: 0,
        sustSum: 0,
        varSum: 0,
      };
      cur.orders += 1;
      cur.spend += r.order_value;
      cur.onTime += r.on_time_delivery ? 1 : 0;
      cur.defectSum += r.defect_rate_pct;
      cur.sustSum += r.sustainability_rating;
      cur.varSum += r.delivery_variance_days;
      map.set(r.supplier, cur);
    }
    return Array.from(map.entries()).map(([sup, v]) => ({
      sup,
      orders: v.orders,
      spend: v.spend,
      onTimePct: (v.onTime / v.orders) * 100,
      avgDefectPct: v.defectSum / v.orders,
      avgSust: v.sustSum / v.orders,
      avgVariance: v.varSum / v.orders,
    }));
  }, [filtered]);

  const deliveryOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 50, right: 50, top: 54, bottom: 38 },
      xAxis: {
        type: "category",
        data: supplierSummary.map((s) => s.sup),
        axisLabel: { fontSize: 11, interval: 0 },
      },
      yAxis: [
        { type: "value", name: "On-Time (%)", nameGap: 14, max: 100, nameTextStyle: { fontSize: 11 } },
        { type: "value", name: "Defect (%)", nameGap: 14, nameTextStyle: { fontSize: 11 } },
      ],
      series: [
        {
          name: "On-Time Rate %",
          type: "bar",
          data: supplierSummary.map((s) => Number(s.onTimePct.toFixed(1))),
          itemStyle: { color: "#0F766E" },
        },
        {
          name: "Defect Rate %",
          type: "line",
          yAxisIndex: 1,
          data: supplierSummary.map((s) => Number(s.avgDefectPct.toFixed(2))),
          itemStyle: { color: "#B91C1C" },
        },
      ],
    }),
    [supplierSummary]
  );

  const statusBreakdownOption = useMemo(() => {
    const counts = new Map<string, number>();
    for (const r of filtered) {
      counts.set(r.delivery_performance, (counts.get(r.delivery_performance) ?? 0) + 1);
    }
    const ordered = DELIVERY_STATUS_ORDER.filter((s) => (counts.get(s.label) ?? 0) > 0).map(
      (s) => ({ label: s.label, color: s.color, count: counts.get(s.label) ?? 0 })
    );
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 100, right: 24, top: 20, bottom: 28 },
      xAxis: { type: "value" },
      yAxis: { type: "category", inverse: true, data: ordered.map((e) => e.label) },
      series: [
        {
          type: "bar",
          data: ordered.map((e) => ({
            value: e.count,
            itemStyle: { color: e.color, borderRadius: [0, 3, 3, 0] },
          })),
        },
      ],
    };
  }, [filtered]);

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900">Supply Chain &amp; Quality</h1>
          <p className="mt-1 text-xs text-slate-600">
            Supplier lead-time adherence, defect incidence, and sustainability ratings across PO receipts.
          </p>
        </div>
        <div className="w-full sm:w-64">
          <Select label="Supplier Filter" value={supplier} onValueChange={setSupplier} options={suppliers.map((s) => ({ value: s, label: s }))} />
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard label="Purchase Orders" value={formatCompactNumber(kpis.orders)} delta={`${supplierSummary.length} active suppliers`} />
        <KpiCard label="Total Order Value" value={formatCompactCurrency(kpis.spend)} delta="Cumulative PO spend" />
        <KpiCard
          label="On-Time Delivery"
          value={formatPct(kpis.onTimeRate, 1)}
          delta="Against promised dock date"
          tone={kpis.onTimeRate >= 85 ? "positive" : "amber"}
        />
        <KpiCard
          label="Average Defect Rate"
          value={formatPct(kpis.defectRate, 2)}
          delta="Quality control rejection %"
          tone={kpis.defectRate <= 1 ? "positive" : "amber"}
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader><CardTitle>On-Time Rate vs Defect Rate by Supplier</CardTitle></CardHeader>
          <CardContent><EChart option={deliveryOption} height={310} ariaLabel="Supplier on-time vs defect rate chart" /></CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle>Delivery Timeliness Distribution</CardTitle></CardHeader>
          <CardContent><EChart option={statusBreakdownOption} height={310} ariaLabel="Delivery status distribution chart" /></CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader><CardTitle>Supplier Scorecard</CardTitle></CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Supplier</TableHead>
                <TableHead className="text-right">Orders</TableHead>
                <TableHead className="text-right">Order Value</TableHead>
                <TableHead className="text-right">On-Time %</TableHead>
                <TableHead className="text-right">Avg Variance (d)</TableHead>
                <TableHead className="text-right">Defect Rate %</TableHead>
                <TableHead className="text-right">ESG Rating</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {supplierSummary.map((row) => (
                <TableRow key={row.sup}>
                  <TableCell className="font-medium">{row.sup}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{row.orders}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactCurrency(row.spend)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.onTimePct, 1)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{row.avgVariance.toFixed(1)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.avgDefectPct, 2)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{row.avgSust.toFixed(2)} / 5</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
