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
import { formatCompactNumber, formatPct } from "@/lib/format";
import type { EsgRow } from "@/lib/types";

interface EsgViewProps {
  esg: EsgRow[];
}

export function EsgView({ esg }: EsgViewProps) {
  const facilities = useMemo(
    () => ["All", ...Array.from(new Set(esg.map((r) => r.facility))).sort()],
    [esg]
  );
  const productLines = useMemo(
    () => ["All", ...Array.from(new Set(esg.map((r) => r.product_line))).sort()],
    [esg]
  );

  const [facility, setFacility] = useState("All");
  const [productLine, setProductLine] = useState("All");

  const filtered = useMemo(
    () =>
      esg.filter(
        (r) =>
          (facility === "All" || r.facility === facility) &&
          (productLine === "All" || r.product_line === productLine)
      ),
    [esg, facility, productLine]
  );

  const kpis = useMemo(() => {
    const emissions = filtered.reduce((a, r) => a + r.total_emissions_kg_co2, 0);
    const waste = filtered.reduce((a, r) => a + r.total_waste_generated_kg, 0);
    const waterUsed = filtered.reduce((a, r) => a + r.total_water_usage_liters, 0);
    const waterRecycled = filtered.reduce((a, r) => a + r.total_water_recycled_liters, 0);
    const avgPcr =
      filtered.length > 0
        ? filtered.reduce((a, r) => a + r.avg_recycled_material_pct, 0) / filtered.length
        : 0;
    const avgScore =
      filtered.length > 0
        ? filtered.reduce((a, r) => a + r.sustainability_score, 0) / filtered.length
        : 0;
    const waterRate = waterUsed > 0 ? (waterRecycled / waterUsed) * 100 : 0;
    return { emissions, waste, waterRate, avgPcr, avgScore };
  }, [filtered]);

  const emissionsByMonthOption = useMemo(() => {
    const months = Array.from(new Set(filtered.map((r) => r.date.slice(0, 7)))).sort();
    const lines = Array.from(new Set(filtered.map((r) => r.product_line))).sort();
    const colors = ["#0F766E", "#1D4ED8", "#B45309", "#64748B", "#B91C1C"];
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 54, right: 20, top: 68, bottom: 30 },
      xAxis: { type: "category", data: months },
      yAxis: {
        type: "value",
        name: "t CO2e",
        nameGap: 14,
        nameTextStyle: { fontSize: 11 },
      },
      series: lines.map((line, i) => ({
        name: line,
        type: "line",
        data: months.map((m) =>
          Number(
            (
              filtered
                .filter((r) => r.date.slice(0, 7) === m && r.product_line === line)
                .reduce((a, r) => a + r.total_emissions_kg_co2, 0) / 1000
            ).toFixed(2)
          )
        ),
        itemStyle: { color: colors[i % colors.length] },
      })),
    };
  }, [filtered]);

  const materialMixOption = useMemo(() => {
    const lines = Array.from(new Set(filtered.map((r) => r.product_line))).sort();
    const avg = (line: string, key: "avg_recycled_material_pct" | "avg_virgin_material_pct") => {
      const subset = filtered.filter((r) => r.product_line === line);
      return subset.length > 0
        ? Number((subset.reduce((a, r) => a + r[key], 0) / subset.length).toFixed(1))
        : 0;
    };
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 48, right: 16, top: 48, bottom: 48 },
      xAxis: { type: "category", data: lines, axisLabel: { fontSize: 11, interval: 0, rotate: 12 } },
      yAxis: { type: "value", max: 100, axisLabel: { formatter: "{value}%" } },
      series: [
        {
          name: "Recycled Content (%)",
          type: "bar",
          stack: "mix",
          data: lines.map((l) => avg(l, "avg_recycled_material_pct")),
          itemStyle: { color: "#0F766E" },
        },
        {
          name: "Virgin Material (%)",
          type: "bar",
          stack: "mix",
          data: lines.map((l) => avg(l, "avg_virgin_material_pct")),
          itemStyle: { color: "#CBD5E1" },
        },
      ],
    };
  }, [filtered]);

  const facilitySummary = useMemo(() => {
    const map = new Map<string, { co2: number; kwh: number; pcrSum: number; scoreSum: number; cnt: number }>();
    for (const r of filtered) {
      const cur = map.get(r.facility) ?? { co2: 0, kwh: 0, pcrSum: 0, scoreSum: 0, cnt: 0 };
      cur.co2 += r.total_emissions_kg_co2;
      cur.kwh += r.total_energy_consumption_kwh;
      cur.pcrSum += r.avg_recycled_material_pct;
      cur.scoreSum += r.sustainability_score;
      cur.cnt += 1;
      map.set(r.facility, cur);
    }
    return Array.from(map.entries()).map(([fac, v]) => ({
      fac,
      co2: v.co2,
      kwh: v.kwh,
      avgPcr: v.pcrSum / v.cnt,
      avgScore: v.scoreSum / v.cnt,
    }));
  }, [filtered]);

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900">ESG &amp; Material Flow</h1>
          <p className="mt-1 text-xs text-slate-600">
            Facility emissions, PCR vs virgin material balances, and water conservation across production batches.
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 w-full sm:w-96">
          <Select label="Facility" value={facility} onValueChange={setFacility} options={facilities.map((f) => ({ value: f, label: f }))} />
          <Select label="Product Line" value={productLine} onValueChange={setProductLine} options={productLines.map((p) => ({ value: p, label: p }))} />
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard
          label="Total Emissions"
          value={formatCompactNumber(kpis.emissions / 1000, " t")}
          delta={`${filtered.length} batch-month records`}
        />
        <KpiCard
          label="Avg Recycled Content"
          value={formatPct(kpis.avgPcr, 1)}
          delta="Weighted PCR mean"
          tone="positive"
        />
        <KpiCard
          label="Water Recycling Rate"
          value={formatPct(kpis.waterRate, 1)}
          delta="Closed-loop recovery"
        />
        <KpiCard
          label="Sustainability Score"
          value={`${kpis.avgScore.toFixed(1)} / 100`}
          delta={`Waste ${formatCompactNumber(kpis.waste / 1000, " t")}`}
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader><CardTitle>Monthly Emissions by Product Line</CardTitle></CardHeader>
          <CardContent><EChart option={emissionsByMonthOption} height={320} ariaLabel="Monthly emissions by product line" /></CardContent>
        </Card>
        <Card>
          <CardHeader><CardTitle>Recycled vs Virgin Material Balance</CardTitle></CardHeader>
          <CardContent><EChart option={materialMixOption} height={320} ariaLabel="Recycled vs virgin material composition" /></CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader><CardTitle>Plant Sustainability Breakdown</CardTitle></CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Facility</TableHead>
                <TableHead className="text-right">CO2e (t)</TableHead>
                <TableHead className="text-right">Energy (MWh)</TableHead>
                <TableHead className="text-right">Avg PCR %</TableHead>
                <TableHead className="text-right">ESG Score</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {facilitySummary.map((row) => (
                <TableRow key={row.fac}>
                  <TableCell className="font-medium">{row.fac}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactNumber(row.co2 / 1000, " t")}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatCompactNumber(row.kwh / 1000, " MWh")}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{formatPct(row.avgPcr, 1)}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{row.avgScore.toFixed(1)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
