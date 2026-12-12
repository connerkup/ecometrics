import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { KpiCard } from "@/components/ui/kpi-card";
import { Select } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { Switch } from "@/components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Button } from "@/components/ui/button";
import { calculatePortfolioEprExposure } from "@/lib/eprEconomics";
import {
  formatBps,
  formatCompactCurrency,
  formatCompactNumber,
  formatPct,
} from "@/lib/format";
import type { EprConfig, EsgRow, FinanceRow } from "@/lib/types";

interface EprExposureTabProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  eprConfig: EprConfig;
}

const SHORT_PRODUCT_LABELS: Record<string, string> = {
  "Plastic Containers": "Plastics",
  "Glass Bottles": "Glass",
  "Aluminum Cans": "Aluminum",
  "Paper Packaging": "Paper",
  "Biodegradable Packaging": "Biodeg.",
};

export function EprExposureTab({ finance, esg, eprConfig }: EprExposureTabProps) {
  const scheduleKeys = Object.keys(eprConfig.schedules);
  const [jurisdiction, setJurisdiction] = useState<string>("oregon_2026");
  const [coveredSharePct, setCoveredSharePct] = useState<number>(100);
  const [applyEcoMod, setApplyEcoMod] = useState<boolean>(true);
  const [rateOverrides, setRateOverrides] = useState<Record<string, Record<string, number>>>({});
  const [showRates, setShowRates] = useState<boolean>(false);

  const schedule = eprConfig.schedules[jurisdiction] ?? eprConfig.schedules[scheduleKeys[0]];
  const currentOverrides = rateOverrides[jurisdiction] ?? {};

  const exposure = useMemo(
    () =>
      calculatePortfolioEprExposure(
        finance,
        esg,
        eprConfig,
        jurisdiction,
        applyEcoMod,
        currentOverrides,
        coveredSharePct / 100
      ),
    [finance, esg, eprConfig, jurisdiction, applyEcoMod, currentOverrides, coveredSharePct]
  );

  const totals = useMemo(() => {
    const rev = exposure.reduce((s, r) => s + r.total_revenue, 0);
    const preProfit = exposure.reduce((s, r) => s + r.total_profit_margin, 0);
    const netEpr = exposure.reduce((s, r) => s + r.net_epr_fee_usd, 0);
    const postProfit = exposure.reduce((s, r) => s + r.post_epr_profit_usd, 0);
    const ecoSavings = exposure.reduce((s, r) => s + r.eco_mod_savings_usd, 0);
    const preMargin = rev > 0 ? (preProfit / rev) * 100 : 0;
    const postMargin = rev > 0 ? (postProfit / rev) * 100 : 0;
    const topLine = exposure[0];
    const topSharePct = netEpr > 0 && topLine ? (topLine.net_epr_fee_usd / netEpr) * 100 : 0;
    return { rev, netEpr, postMargin, preMargin, ecoSavings, topLine, topSharePct };
  }, [exposure]);

  const marginChartOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 54, right: 20, top: 56, bottom: 40 },
      xAxis: {
        type: "category",
        data: exposure.map((r) => SHORT_PRODUCT_LABELS[r.product_line] ?? r.product_line),
        axisLabel: { fontSize: 11, interval: 0 },
      },
      yAxis: {
        type: "value",
        name: "Margin (%)",
        nameGap: 14,
        nameTextStyle: { fontSize: 11 },
        axisLabel: { formatter: "{value}%" },
      },
      series: [
        {
          name: "Pre-EPR Net Margin",
          type: "bar",
          data: exposure.map((r) => Number(r.pre_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#1D4ED8", borderRadius: [3, 3, 0, 0] },
        },
        {
          name: "Post-EPR Net Margin",
          type: "bar",
          data: exposure.map((r) => Number(r.post_epr_margin_pct.toFixed(2))),
          itemStyle: { color: "#0F766E", borderRadius: [3, 3, 0, 0] },
        },
      ],
    }),
    [exposure]
  );

  const handleRateChange = (productLine: string, val: string) => {
    const num = Number(val);
    if (!Number.isFinite(num) || num < 0) return;
    setRateOverrides((prev) => ({
      ...prev,
      [jurisdiction]: { ...(prev[jurisdiction] ?? {}), [productLine]: num },
    }));
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardContent className="pt-5 grid grid-cols-1 md:grid-cols-3 gap-4 items-end">
          <Select
            label="Statutory Jurisdiction Schedule"
            value={jurisdiction}
            onValueChange={setJurisdiction}
            options={scheduleKeys.map((k) => ({
              value: k,
              label: eprConfig.schedules[k].label,
            }))}
          />
          <div className="space-y-1">
            <div className="flex justify-between text-xs font-medium text-slate-600">
              <span>Covered EPR Sales Share</span>
              <span className="font-mono-tabular text-slate-900">{coveredSharePct}%</span>
            </div>
            <Slider
              aria-label="Covered EPR Sales Share Percentage"
              min={10}
              max={100}
              step={5}
              value={[coveredSharePct]}
              onValueChange={([v]) => setCoveredSharePct(v)}
            />
          </div>
          <div className="flex items-center justify-between rounded-md border border-slate-200 px-3 py-2">
            <div>
              <div className="text-xs font-medium text-slate-800">Eco-Modulation Adjustments</div>
              <div className="text-[11px] text-slate-500">PCR bonus / low-recyclability malus</div>
            </div>
            <Switch
              aria-label="Toggle Eco-Modulation Adjustments"
              checked={applyEcoMod}
              onCheckedChange={setApplyEcoMod}
            />
          </div>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard
          label="Annualized Statutory EPR Fee"
          value={formatCompactCurrency(totals.netEpr)}
          delta={`${exposure.length} product lines at ${coveredSharePct}% coverage`}
        />
        <KpiCard
          label="EPR Share of Revenue"
          value={formatPct(totals.rev > 0 ? (totals.netEpr / totals.rev) * 100 : 0)}
          delta={`Base rev ${formatCompactCurrency(totals.rev)}`}
          tone="amber"
        />
        <KpiCard
          label="Post-EPR Net Margin"
          value={formatPct(totals.postMargin)}
          delta={`${(totals.postMargin - totals.preMargin).toFixed(2)} pp vs pre-EPR (${totals.preMargin.toFixed(2)}%)`}
          tone="negative"
        />
        <KpiCard
          label="Net Eco-Modulation Credit"
          value={formatCompactCurrency(Math.abs(totals.ecoSavings))}
          delta={
            totals.ecoSavings >= 0
              ? "Fee reduction from PCR credits"
              : "Net malus surcharge"
          }
          tone={totals.ecoSavings >= 0 ? "positive" : "negative"}
        />
      </div>

      {totals.topLine && (
        <div className="rounded-md border border-amber-200 bg-amber-50/70 px-3.5 py-2.5 text-xs text-amber-950">
          <span className="font-semibold">Key Exposure Concentration:</span>{" "}
          <span className="font-medium">{totals.topLine.product_line}</span> absorbs{" "}
          <span className="font-mono-tabular font-semibold">{totals.topSharePct.toFixed(1)}%</span>{" "}
          of statutory dues ({formatCompactCurrency(totals.topLine.net_epr_fee_usd)}), compressing segment margin from{" "}
          <span className="font-mono-tabular">{totals.topLine.pre_epr_margin_pct.toFixed(2)}%</span> to{" "}
          <span className="font-mono-tabular font-semibold">{totals.topLine.post_epr_margin_pct.toFixed(2)}%</span>{" "}
          (-{totals.topLine.margin_compression_bps.toFixed(0)} bps).
        </div>
      )}

      <Card>
        <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <CardTitle>Pre- vs Post-EPR Net Margin by Product Line</CardTitle>
            <CardDescription>{schedule.source_note}</CardDescription>
          </div>
          <Button variant="outline" size="sm" className="self-start sm:self-auto" onClick={() => setShowRates((p) => !p)}>
            {showRates ? "Hide $/lb Rate Editor" : "Edit $/lb Base Rates"}
          </Button>
        </CardHeader>
        <CardContent>
          {showRates && (
            <div className="mb-4 rounded-md border border-slate-200 bg-slate-50 p-3">
              <div className="flex items-center justify-between mb-2">
                <span className="text-xs font-semibold text-slate-800">
                  Editable Base Rates ($/lb): {schedule.label}
                </span>
                <Button
                  variant="ghost"
                  size="sm"
                  onClick={() =>
                    setRateOverrides((prev) => ({ ...prev, [jurisdiction]: {} }))
                  }
                >
                  Reset Defaults
                </Button>
              </div>
              <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2">
                {exposure.map((r) => (
                  <label
                    key={r.product_line}
                    className="flex items-center justify-between gap-2 rounded bg-white border border-slate-200 px-2.5 py-1.5 text-xs"
                  >
                    <span className="text-slate-700 truncate">{r.product_line}</span>
                    <input
                      type="number"
                      min={0}
                      max={5}
                      step="any"
                      value={currentOverrides[r.product_line] ?? r.base_rate_per_lb}
                      onChange={(e) => handleRateChange(r.product_line, e.target.value)}
                      className="w-20 rounded border border-slate-200 px-1.5 py-0.5 text-right font-mono-tabular"
                    />
                  </label>
                ))}
              </div>
            </div>
          )}
          <EChart
            option={marginChartOption}
            height={320}
            ariaLabel="Pre vs Post EPR Margin grouped bar chart"
          />
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Product Line EPR Fee &amp; Margin Compression Breakdown</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Product Line</TableHead>
                <TableHead className="text-right">Covered lb</TableHead>
                <TableHead className="text-right">Base $/lb</TableHead>
                <TableHead className="text-right">Eco-Mod</TableHead>
                <TableHead className="text-right">Eff. $/lb</TableHead>
                <TableHead className="text-right">Net EPR Fee</TableHead>
                <TableHead className="text-right">EPR % Rev</TableHead>
                <TableHead className="text-right">Compression</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {exposure.map((row) => (
                <TableRow key={row.product_line}>
                  <TableCell className="font-medium text-slate-900">{row.product_line}</TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {formatCompactNumber(row.covered_weight_lb, " lb")}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    ${row.base_rate_per_lb.toFixed(3)}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {row.eco_mod_factor.toFixed(3)}x
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    ${row.effective_rate_per_lb.toFixed(3)}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular font-semibold">
                    {formatCompactCurrency(row.net_epr_fee_usd)}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {formatPct(row.epr_pct_of_revenue)}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular text-red-700">
                    -{formatBps(row.margin_compression_bps)}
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
