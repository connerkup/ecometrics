import { useMemo, useState } from "react";
import { ArrowRight, BarChart3, FileSpreadsheet, Scale, TrendingUp } from "lucide-react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { KpiCard } from "@/components/ui/kpi-card";
import { Select } from "@/components/ui/select";
import { calculatePortfolioEprExposure } from "@/lib/eprEconomics";
import { formatCompactCurrency, formatPct } from "@/lib/format";
import type { CatalogData, EprConfig, EsgRow, FinanceRow } from "@/lib/types";
import type { EprTabId } from "@/views/EprTcoView";

interface CommandCenterViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  eprConfig: EprConfig;
  catalog: CatalogData;
  onNavigate: (view: ViewId, eprTab?: EprTabId) => void;
}

export function CommandCenterView({
  finance,
  esg,
  eprConfig,
  catalog,
  onNavigate,
}: CommandCenterViewProps) {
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
    const preMarginPct = rev > 0 ? (preProfit / rev) * 100 : 0;
    const eprBps = rev > 0 ? (eprFee / rev) * 10000 : 0;
    const avgPcr =
      esg.length > 0
        ? esg.reduce((s, r) => s + r.avg_recycled_material_pct, 0) / esg.length
        : 0;
    const topRisk = [...exposure].sort(
      (a, b) => b.margin_compression_bps - a.margin_compression_bps
    )[0];

    return { rev, preMarginPct, eprFee, eprBps, avgPcr, topRisk };
  }, [exposure, esg]);

  const marginBarOption = useMemo(() => {
    const ordered = [...exposure].sort(
      (a, b) => b.margin_compression_bps - a.margin_compression_bps
    );
    const shortNames: Record<string, string> = {
      "Plastic Containers": "Plastics",
      "Glass Bottles": "Glass",
      "Aluminum Cans": "Aluminum",
      "Paper Packaging": "Paper",
      "Biodegradable Packaging": "Biodeg.",
    };
    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 82, right: 24, top: 44, bottom: 28 },
      xAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      yAxis: {
        type: "category",
        inverse: true,
        data: ordered.map((r) => shortNames[r.product_line] ?? r.product_line),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Pre-EPR Margin %",
          type: "bar",
          data: ordered.map((r) => Number(r.pre_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#1D4ED8", borderRadius: [0, 3, 3, 0] },
        },
        {
          name: "Post-EPR Margin %",
          type: "bar",
          data: ordered.map((r) => Number(r.post_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#0F766E", borderRadius: [0, 3, 3, 0] },
        },
      ],
    };
  }, [exposure]);

  const launchCards: Array<{
    title: string;
    desc: string;
    cta: string;
    icon: typeof Scale;
    onClick: () => void;
  }> = [
    {
      title: "Material Swap & Freight Radius",
      desc: "Compare EPS vs molded fiber or PP vs paperboard across BOM, cube density, haul distance, and EPR.",
      cta: "Open TCO Analyzer",
      icon: Scale,
      onClick: () => onNavigate("epr", "swap"),
    },
    {
      title: "Upload Your Own SKU BOM (Local)",
      desc: "Parse any packaging BOM CSV 100% client-side across OR, CO, CA SB 54, and multi-state mix.",
      cta: "Launch BOM Tool",
      icon: FileSpreadsheet,
      onClick: () => onNavigate("epr", "custom-bom"),
    },
    {
      title: "Warehouse Analytics (P&L, ESG, POs)",
      desc: "Explore 73k sales and 36.5k plant batch records modeled across dbt staging, fact, and mart tables.",
      cta: "View Overview",
      icon: BarChart3,
      onClick: () => onNavigate("overview"),
    },
    {
      title: "Time-Series Forecast & dbt Catalog",
      desc: "Run Holt smoothing or harmonic OLS forecasts and inspect schemas across all 15 DuckDB tables.",
      cta: "Open Forecasting",
      icon: TrendingUp,
      onClick: () => onNavigate("forecasting"),
    },
  ];

  return (
    <div className="space-y-4">
      {/* Compact Context Framing */}
      <Card>
        <CardContent className="pt-5 pb-5 flex flex-col lg:flex-row lg:items-center lg:justify-between gap-4">
          <div className="space-y-1.5 max-w-3xl">
            <h1 className="text-xl font-semibold tracking-tight text-slate-900">
              EcoMetrics Packaging Intelligence &amp; US EPR Workbench
            </h1>
            <p className="text-xs leading-relaxed text-slate-600">
              End-to-end dbt + DuckDB analytics warehouse and US statutory EPR / landed-TCO workbench
              modeled on a {formatCompactCurrency(summary.rev)} synthetic multi-plant manufacturer
              (PackagingCo, 3 plants, 5 product lines) paired with public CAA Oregon, Colorado, and
              California SB 54 fee schedules.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2 shrink-0">
            <Button onClick={() => onNavigate("epr", "exposure")}>
              Open EPR &amp; TCO Simulator
              <ArrowRight className="h-3.5 w-3.5" />
            </Button>
            <Button variant="outline" onClick={() => onNavigate("epr", "custom-bom")}>
              <FileSpreadsheet className="h-3.5 w-3.5" />
              Analyze Your Own BOM CSV
            </Button>
          </div>
        </CardContent>
      </Card>

      {/* Unified 4-KPI Bridge */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard
          label="PackagingCo Revenue"
          value={formatCompactCurrency(summary.rev)}
          delta={`${formatPct(summary.preMarginPct)} pre-EPR net margin`}
        />
        <KpiCard
          label="Statutory EPR Exposure"
          value={formatCompactCurrency(summary.eprFee)}
          delta={`${schedule.label.split(" ")[0]} · -${summary.eprBps.toFixed(0)} bps`}
          tone="amber"
        />
        <KpiCard
          label="Highest-Risk Product Line"
          value={summary.topRisk ? summary.topRisk.product_line : "-"}
          delta={
            summary.topRisk
              ? `-${summary.topRisk.margin_compression_bps.toFixed(0)} bps (${summary.topRisk.pre_epr_margin_pct.toFixed(2)}% -> ${summary.topRisk.post_epr_margin_pct.toFixed(2)}%)`
              : "No exposure rows"
          }
          tone="negative"
        />
        <KpiCard
          label="dbt / DuckDB Warehouse"
          value={`${catalog.table_count} Tables`}
          delta={`${formatPct(summary.avgPcr, 1)} avg PCR · client-side`}
          tone="positive"
        />
      </div>

      {/* Preview Chart + Quick-Jump Module Grid */}
      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <Card className="lg:col-span-3">
          <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
            <div>
              <CardTitle>Pre- vs Post-EPR Net Margin Impact</CardTitle>
              <CardDescription>
                Ranked by margin compression: {schedule.label}
              </CardDescription>
            </div>
            <div className="w-full sm:w-56">
              <Select
                aria-label="Command center EPR jurisdiction"
                value={jurisdiction}
                onValueChange={setJurisdiction}
                options={Object.values(eprConfig.schedules).map((s) => ({
                  value: s.key,
                  label: s.label,
                }))}
              />
            </div>
          </CardHeader>
          <CardContent>
            <EChart
              option={marginBarOption}
              height={320}
              ariaLabel="Pre vs Post EPR margin horizontal bar preview"
            />
          </CardContent>
        </Card>

        <div className="lg:col-span-2 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-1 gap-3">
          {launchCards.map((card) => {
            const Icon = card.icon;
            return (
              <button
                key={card.title}
                type="button"
                onClick={card.onClick}
                className="group text-left rounded-lg border border-slate-200 bg-white p-4 hover:border-slate-400 transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-slate-900 cursor-pointer flex flex-col justify-between gap-2"
              >
                <div className="flex items-start gap-3">
                  <span className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-md bg-slate-100 text-slate-800 group-hover:bg-slate-900 group-hover:text-white transition-colors">
                    <Icon className="h-4 w-4" />
                  </span>
                  <div className="space-y-0.5">
                    <div className="text-xs font-semibold text-slate-900">{card.title}</div>
                    <p className="text-[11px] leading-relaxed text-slate-600">{card.desc}</p>
                  </div>
                </div>
                <div className="flex items-center justify-end text-[11px] font-medium text-teal-700 group-hover:translate-x-0.5 transition-transform">
                  <span>{card.cta}</span>
                  <ArrowRight className="ml-1 h-3 w-3" />
                </div>
              </button>
            );
          })}
        </div>
      </div>
    </div>
  );
}
