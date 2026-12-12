import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { KpiCard } from "@/components/ui/kpi-card";
import { Select } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { runTimeSeriesForecast, type ForecastModelType } from "@/lib/forecasting";
import { formatCompactCurrency, formatCompactNumber, formatPct } from "@/lib/format";
import type { EsgRow, FinanceRow } from "@/lib/types";

interface ForecastingViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
}

export function ForecastingView({ finance, esg }: ForecastingViewProps) {
  const productLines = useMemo(
    () => ["All", ...Array.from(new Set(finance.map((r) => r.product_line))).sort()],
    [finance]
  );
  const [metric, setMetric] = useState<"revenue" | "units" | "emissions">("revenue");
  const [productLine, setProductLine] = useState("All");
  const [model, setModel] = useState<ForecastModelType>("trend_seasonality");
  const [horizon, setHorizon] = useState(12);

  const series = useMemo(() => {
    const map = new Map<string, number>();
    if (metric === "emissions") {
      for (const r of esg) {
        if (productLine !== "All" && r.product_line !== productLine) continue;
        map.set(r.date, (map.get(r.date) ?? 0) + r.total_emissions_kg_co2 / 1000);
      }
    } else {
      for (const r of finance) {
        if (productLine !== "All" && r.product_line !== productLine) continue;
        const val = metric === "revenue" ? r.total_revenue : r.total_units_sold;
        map.set(r.date, (map.get(r.date) ?? 0) + val);
      }
    }
    return Array.from(map.entries())
      .map(([date, value]) => ({ date, value }))
      .sort((a, b) => a.date.localeCompare(b.date));
  }, [finance, esg, metric, productLine]);

  const result = useMemo(
    () => runTimeSeriesForecast(series, horizon, model),
    [series, horizon, model]
  );

  const chartOption = useMemo(
    () => ({
      tooltip: { trigger: "axis" },
      legend: {
        top: 0,
        left: "center",
        data: ["Historical Actual", "Forecast", "90% Confidence Band"],
        textStyle: { fontSize: 11 },
      },
      grid: { left: 66, right: 20, top: 52, bottom: 30 },
      xAxis: { type: "category", data: result.points.map((p) => p.date.slice(0, 7)) },
      yAxis: {
        type: "value",
        axisLabel: {
          formatter: (v: number) =>
            metric === "revenue"
              ? `$${(v / 1e6).toFixed(1)}M`
              : formatCompactNumber(v, metric === "emissions" ? " t" : ""),
        },
      },
      series: [
        {
          name: "BandBase",
          type: "line",
          stack: "ci",
          symbol: "none",
          silent: true,
          tooltip: { show: false },
          lineStyle: { opacity: 0 },
          areaStyle: { opacity: 0 },
          data: result.points.map((p) => (p.lower !== null ? Math.round(p.lower) : null)),
        },
        {
          name: "90% Confidence Band",
          type: "line",
          stack: "ci",
          symbol: "none",
          lineStyle: { opacity: 0 },
          itemStyle: { color: "#94A3B8" },
          areaStyle: { color: "rgba(15, 118, 110, 0.14)" },
          data: result.points.map((p) =>
            p.upper !== null && p.lower !== null ? Math.max(0, Math.round(p.upper - p.lower)) : null
          ),
        },
        {
          name: "Historical Actual",
          type: "line",
          data: result.points.map((p) => (p.actual !== null ? Math.round(p.actual) : null)),
          itemStyle: { color: "#0F172A" },
          lineStyle: { width: 2.5 },
        },
        {
          name: "Forecast",
          type: "line",
          data: result.points.map((p) => (p.forecast !== null ? Math.round(p.forecast) : null)),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5, type: "dashed" },
        },
      ],
    }),
    [result, metric]
  );

  const formatMetricVal = (v: number) =>
    metric === "revenue"
      ? formatCompactCurrency(v)
      : formatCompactNumber(v, metric === "emissions" ? " t" : "");

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight text-slate-900">Time-Series Forecasting</h1>
        <p className="mt-1 text-xs text-slate-600">
          Deterministic browser-executed forecasting (Holt Exponential Smoothing, OLS Trend + Harmonic Seasonality, Moving Average) with 90% confidence bands.
        </p>
      </div>

      <Card>
        <CardContent className="pt-5 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 items-end">
          <Select
            label="Target Metric"
            value={metric}
            onValueChange={(v) => setMetric(v as "revenue" | "units" | "emissions")}
            options={[
              { value: "revenue", label: "Monthly Revenue ($)" },
              { value: "units", label: "Units Sold" },
              { value: "emissions", label: "Emissions (t CO2e)" },
            ]}
          />
          <Select
            label="Product Line"
            value={productLine}
            onValueChange={setProductLine}
            options={productLines.map((p) => ({ value: p, label: p }))}
          />
          <Select
            label="Model"
            value={model}
            onValueChange={(v) => setModel(v as ForecastModelType)}
            options={[
              { value: "trend_seasonality", label: "Trend + 12m Seasonality (OLS)" },
              { value: "exponential_smoothing", label: "Holt Exponential Smoothing" },
              { value: "moving_average", label: "3-Month Moving Average" },
            ]}
          />
          <div className="space-y-1">
            <div className="flex justify-between text-xs text-slate-600">
              <span>Horizon (months)</span>
              <span className="font-mono-tabular text-slate-900">{horizon}m</span>
            </div>
            <Slider min={3} max={24} step={3} value={[horizon]} onValueChange={([v]) => setHorizon(v)} />
          </div>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <KpiCard label={`Projected ${horizon}m Total`} value={formatMetricVal(result.projectedTotal)} delta={`Across ${horizon}-month horizon`} />
        <KpiCard
          label="Implied Run-Rate Delta"
          value={`${result.growthPct >= 0 ? "+" : ""}${result.growthPct.toFixed(1)}%`}
          delta="Forecast vs trailing avg"
          tone={result.growthPct >= 0 ? "positive" : "negative"}
        />
        <KpiCard
          label="In-Sample Fit Error (MAPE)"
          value={formatPct(result.mape, 2)}
          delta={`RMSE ${formatMetricVal(result.rmse)}`}
        />
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Historical Trajectory &amp; {horizon}-Month Projection</CardTitle>
          <CardDescription>Computed client-side in TypeScript from monthly dbt aggregations</CardDescription>
        </CardHeader>
        <CardContent>
          <EChart option={chartOption} height={360} ariaLabel="Time-series forecast chart with shaded confidence band" />
        </CardContent>
      </Card>
    </div>
  );
}
