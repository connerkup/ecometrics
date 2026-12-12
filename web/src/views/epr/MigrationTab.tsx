import { useMemo, useState } from "react";
import { Download } from "lucide-react";
import { EChart } from "@/components/charts/EChart";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { simulateMaterialMigration } from "@/lib/eprEconomics";
import {
  formatCompactCurrency,
  formatCompactNumber,
  formatPct,
  formatSignedCurrency,
  objectsToCsv,
  triggerFileDownload,
} from "@/lib/format";
import type { EprConfig, EsgRow, FinanceRow } from "@/lib/types";

interface MigrationTabProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  eprConfig: EprConfig;
}

function formatSummaryMetric(metricName: string, val: number, isDelta = false): string {
  if (metricName.includes("(%)")) {
    const sign = isDelta && val > 0 ? "+" : isDelta && val < 0 ? "-" : "";
    return `${sign}${Math.abs(val).toFixed(2)}${isDelta ? " pp" : "%"}`;
  }
  if (metricName.includes("Emissions")) {
    const tons = val / 1000;
    const sign = isDelta && tons > 0 ? "+" : "";
    return `${sign}${formatCompactNumber(tons, " t")}`;
  }
  if (!isDelta) return formatCompactCurrency(val);
  if (Math.abs(val) < 0.5) return "$0";
  const sign = val > 0 ? "+" : "-";
  const abs = Math.abs(val);
  if (abs >= 1_000_000_000) return `${sign}$${(abs / 1_000_000_000).toFixed(2)}B`;
  if (abs >= 1_000_000) return `${sign}$${(abs / 1_000_000).toFixed(2)}M`;
  if (abs >= 1_000) return `${sign}$${(abs / 1_000).toFixed(0)}K`;
  return `${sign}$${abs.toFixed(0)}`;
}

export function MigrationTab({ finance, esg, eprConfig }: MigrationTabProps) {
  const [region, setRegion] = useState("All");
  const [segment, setSegment] = useState("All");
  const [jurisdiction, setJurisdiction] = useState("oregon_2026");
  const [migrationPct, setMigrationPct] = useState(50);
  const [bomDeltaPct, setBomDeltaPct] = useState(6);
  const [weightRatio, setWeightRatio] = useState(1.05);
  const [cubeSavingsPct, setCubeSavingsPct] = useState(4);
  const [emissionsRedPct, setEmissionsRedPct] = useState(40);

  const regions = useMemo(
    () => ["All", ...Array.from(new Set(finance.map((r) => r.region))).sort()],
    [finance]
  );
  const segments = useMemo(
    () => ["All", ...Array.from(new Set(finance.map((r) => r.customer_segment))).sort()],
    [finance]
  );

  const filteredFinance = useMemo(
    () =>
      finance.filter(
        (r) =>
          (region === "All" || r.region === region) &&
          (segment === "All" || r.customer_segment === segment)
      ),
    [finance, region, segment]
  );

  const sim = useMemo(
    () =>
      simulateMaterialMigration(filteredFinance, esg, eprConfig, {
        sourceProductLine: "Plastic Containers",
        targetProductLine: "Paper Packaging",
        migrationPct,
        bomCostDeltaPct: bomDeltaPct,
        weightRatio,
        freightCubeSavingsPctOfOpex: cubeSavingsPct,
        emissionsReductionPct: emissionsRedPct,
        jurisdiction,
        applyEcoModulation: true,
        coveredShare: 1.0,
      }),
    [
      filteredFinance,
      esg,
      eprConfig,
      migrationPct,
      bomDeltaPct,
      weightRatio,
      cubeSavingsPct,
      emissionsRedPct,
      jurisdiction,
    ]
  );

  const m = sim.metrics;

  const waterfallOption = useMemo(() => {
    const base = Math.round(m.baseline_post_epr_profit_usd);
    const eprSave = Math.round(-m.epr_fee_delta_usd);
    const cogsDelta = Math.round(-m.cogs_delta_usd);
    const opexSave = Math.round(-m.opex_delta_usd);
    const post = Math.round(m.post_migration_profit_usd);

    const step1End = base + eprSave;
    const step2End = step1End + cogsDelta;

    const allLevels = [base, step1End, step2End, post];
    const minLevel = Math.min(...allLevels);
    const maxLevel = Math.max(...allLevels);
    const span = Math.max(1_000_000, maxLevel - minLevel);
    const yMin = Math.max(0, Math.floor((minLevel - span * 0.65) / 1_000_000) * 1_000_000);
    const yMax = Math.ceil((maxLevel + span * 0.45) / 1_000_000) * 1_000_000;

    const assist = [
      0,
      eprSave >= 0 ? base : step1End,
      cogsDelta >= 0 ? step1End : step2End,
      opexSave >= 0 ? step2End : Math.min(step2End, post),
      0,
    ];
    const positive = [
      base,
      eprSave >= 0 ? eprSave : 0,
      cogsDelta >= 0 ? cogsDelta : 0,
      opexSave >= 0 ? opexSave : 0,
      post,
    ];
    const negative = [
      0,
      eprSave < 0 ? Math.abs(eprSave) : 0,
      cogsDelta < 0 ? Math.abs(cogsDelta) : 0,
      opexSave < 0 ? Math.abs(opexSave) : 0,
      0,
    ];

    const fmtDelta = (v: number) =>
      `${v >= 0 ? "+" : "-"}$${(Math.abs(v) / 1_000_000).toFixed(2)}M`;
    const fmtTotal = (v: number) => `$${(v / 1_000_000).toFixed(1)}M`;

    const topLabels = [fmtTotal(base), eprSave >= 0 ? fmtDelta(eprSave) : "", cogsDelta >= 0 ? fmtDelta(cogsDelta) : "", opexSave >= 0 ? fmtDelta(opexSave) : "", fmtTotal(post)];
    const botLabels = ["", eprSave < 0 ? fmtDelta(eprSave) : "", cogsDelta < 0 ? fmtDelta(cogsDelta) : "", opexSave < 0 ? fmtDelta(opexSave) : "", ""];

    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 64, right: 16, top: 28, bottom: 44 },
      xAxis: {
        type: "category",
        data: ["Base\nEBITDA", "EPR\nSavings", "BOM\nDelta", "Cube\nSavings", "Post\nEBITDA"],
        axisLabel: { fontSize: 10, interval: 0, rotate: 0, lineHeight: 13 },
      },
      yAxis: {
        type: "value",
        min: yMin,
        max: yMax,
        axisLabel: {
          formatter: (val: number) => `$${(val / 1_000_000).toFixed(0)}M`,
        },
      },
      series: [
        {
          name: "Base",
          type: "bar",
          stack: "Total",
          itemStyle: { borderColor: "transparent", color: "transparent" },
          emphasis: { itemStyle: { borderColor: "transparent", color: "transparent" } },
          data: assist,
        },
        {
          name: "Positive / Total",
          type: "bar",
          stack: "Total",
          label: {
            show: true,
            position: "top",
            fontSize: 10,
            color: "#0F172A",
            formatter: (p: { dataIndex: number }) => topLabels[p.dataIndex] ?? "",
          },
          data: positive.map((v, i) => ({
            value: v,
            itemStyle: { color: i === 0 || i === 4 ? "#0F172A" : "#0F766E" },
          })),
        },
        {
          name: "Cost Increase",
          type: "bar",
          stack: "Total",
          label: {
            show: true,
            position: "bottom",
            fontSize: 10,
            color: "#DC2626",
            formatter: (p: { dataIndex: number }) => botLabels[p.dataIndex] ?? "",
          },
          itemStyle: { color: "#DC2626" },
          data: negative,
        },
      ],
    };
  }, [m]);

  const handleCsvDownload = () => {
    triggerFileDownload(
      `ecometrics_migration_${jurisdiction}.csv`,
      objectsToCsv(sim.summary_table as unknown as Record<string, unknown>[]),
      "text/csv;charset=utf-8;"
    );
  };

  const handleJsonDownload = () => {
    triggerFileDownload(
      `ecometrics_scenario_${jurisdiction}.json`,
      JSON.stringify(
        {
          jurisdiction,
          region,
          segment,
          migrationPct,
          bomDeltaPct,
          weightRatio,
          cubeSavingsPct,
          emissionsRedPct,
          metrics: m,
        },
        null,
        2
      ),
      "application/json"
    );
  };

  return (
    <div className="space-y-5">
      <div className="rounded-md border border-slate-200/80 bg-slate-50/60 p-4 space-y-4">
        <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
          <Select label="Region Filter" value={region} onValueChange={setRegion} options={regions.map((r) => ({ value: r, label: r }))} />
          <Select label="Segment Filter" value={segment} onValueChange={setSegment} options={segments.map((s) => ({ value: s, label: s }))} />
          <Select
            label="Target Jurisdiction"
            value={jurisdiction}
            onValueChange={setJurisdiction}
            options={Object.values(eprConfig.schedules).map((s) => ({ value: s.key, label: s.label }))}
          />
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4">
          <div>
            <div className="flex justify-between text-xs text-slate-600">
              <span>Plastics -&gt; Paper</span>
              <span className="font-mono-tabular text-slate-900">{migrationPct}%</span>
            </div>
            <Slider min={0} max={100} step={5} value={[migrationPct]} onValueChange={([v]) => setMigrationPct(v)} />
          </div>
          <div>
            <div className="flex justify-between text-xs text-slate-600">
              <span>BOM Cost Delta</span>
              <span className="font-mono-tabular text-slate-900">{bomDeltaPct >= 0 ? `+${bomDeltaPct}` : bomDeltaPct}%</span>
            </div>
            <Slider min={-10} max={25} step={1} value={[bomDeltaPct]} onValueChange={([v]) => setBomDeltaPct(v)} />
          </div>
          <div>
            <div className="flex justify-between text-xs text-slate-600">
              <span>Weight Ratio</span>
              <span className="font-mono-tabular text-slate-900">{weightRatio.toFixed(2)}x</span>
            </div>
            <Slider min={0.7} max={1.4} step={0.05} value={[weightRatio]} onValueChange={([v]) => setWeightRatio(v)} />
          </div>
          <div>
            <div className="flex justify-between text-xs text-slate-600">
              <span>Cube OpEx Savings</span>
              <span className="font-mono-tabular text-slate-900">{cubeSavingsPct}%</span>
            </div>
            <Slider min={0} max={20} step={1} value={[cubeSavingsPct]} onValueChange={([v]) => setCubeSavingsPct(v)} />
          </div>
          <div>
            <div className="flex justify-between text-xs text-slate-600">
              <span>CO2e Reduction</span>
              <span className="font-mono-tabular text-slate-900">{emissionsRedPct}%</span>
            </div>
            <Slider min={0} max={80} step={5} value={[emissionsRedPct]} onValueChange={([v]) => setEmissionsRedPct(v)} />
          </div>
        </div>
      </div>

      <MetricStrip
        items={[
          {
            label: "Post-Migration EPR Fee",
            value: formatCompactCurrency(m.post_migration_epr_fee_usd),
            detail: `${formatSignedCurrency(m.epr_fee_delta_usd)} vs baseline`,
            tone: m.epr_fee_delta_usd <= 0 ? "positive" : "negative",
          },
          {
            label: "Net EBITDA Delta",
            value: formatSignedCurrency(m.net_ebitda_delta_usd),
            detail: `${migrationPct}% Plastics migrated`,
            tone: m.net_ebitda_delta_usd >= 0 ? "positive" : "negative",
          },
          {
            label: "Post-EPR Portfolio Margin",
            value: formatPct(m.post_migration_margin_pct),
            detail: `${(m.post_migration_margin_pct - m.baseline_post_epr_margin_pct) >= 0 ? "+" : ""}${(m.post_migration_margin_pct - m.baseline_post_epr_margin_pct).toFixed(2)} pp`,
          },
          {
            label: "CO2e Delta",
            value: `${formatCompactNumber(m.emissions_delta_kg_co2 / 1000, " t")}`,
            detail: `Down from ${formatCompactNumber(m.baseline_emissions_kg_co2 / 1000, " t")}`,
            tone: m.emissions_delta_kg_co2 <= 0 ? "positive" : "negative",
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader className="flex flex-row items-start justify-between gap-2">
            <div>
              <CardTitle>Portfolio Before vs After Summary</CardTitle>
              <CardDescription>Financial and emissions rollup across selected slice</CardDescription>
            </div>
            <div className="flex items-center gap-1.5 shrink-0">
              <Button variant="outline" size="sm" onClick={handleCsvDownload}>
                <Download className="h-3.5 w-3.5" /> CSV
              </Button>
              <Button variant="outline" size="sm" onClick={handleJsonDownload}>
                <Download className="h-3.5 w-3.5" /> JSON
              </Button>
            </div>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Metric</TableHead>
                  <TableHead className="text-right">Baseline</TableHead>
                  <TableHead className="text-right">Post-Migration</TableHead>
                  <TableHead className="text-right">Delta</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {sim.summary_table.map((row) => (
                  <TableRow key={row.Metric}>
                    <TableCell className="font-medium text-slate-900">
                      {row.Metric === "Production Emissions (kg CO2e)"
                        ? "Production Emissions (t CO2e)"
                        : row.Metric}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatSummaryMetric(row.Metric, row.Baseline, false)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatSummaryMetric(row.Metric, row["Post-Migration"], false)}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold">
                      {formatSummaryMetric(row.Metric, row.Delta, true)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Annual Portfolio EBITDA Bridge ($)</CardTitle>
            <CardDescription>Zoomed Y-axis to highlight EPR, BOM, and cube cost deltas</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={waterfallOption} height={320} ariaLabel="Portfolio EBITDA bridge waterfall chart" />
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
