import { useMemo, useRef, useState } from "react";
import { Download, Upload } from "lucide-react";
import { EChart } from "@/components/charts/EChart";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { evaluateCustomBomEpr, parseBomCsv, SAMPLE_BOM_CSV } from "@/lib/eprEconomics";
import {
  formatCompactCurrency,
  formatCompactNumber,
  formatCurrency,
  objectsToCsv,
  triggerFileDownload,
} from "@/lib/format";
import type { EprConfig } from "@/lib/types";

interface CustomBomTabProps {
  eprConfig: EprConfig;
}

const SHORT_JURISDICTION_LABELS: Record<string, string> = {
  california_2027: "CA SB 54 Prelim",
  colorado_2027: "CO 2027 Final",
  oregon_2027: "OR 2027 Final",
  oregon_2027_base: "OR 2027 Base",
  washington_2027_early: "WA 2027 Early",
  multi_state_us_mix: "US Active Mix",
};

export function CustomBomTab({ eprConfig }: CustomBomTabProps) {
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const [csvText, setCsvText] = useState<string>(SAMPLE_BOM_CSV);
  const [fileName, setFileName] = useState<string>("sample_packaging_bom.csv");
  const [jurisdiction, setJurisdiction] = useState<string>("california_2027");
  const [applyEcoMod, setApplyEcoMod] = useState<boolean>(true);

  const parsed = useMemo(() => parseBomCsv(csvText), [csvText]);
  const evaluation = useMemo(
    () => evaluateCustomBomEpr(parsed.rows, eprConfig, jurisdiction, applyEcoMod),
    [parsed.rows, eprConfig, jurisdiction, applyEcoMod]
  );

  const totalAnnualFee = evaluation.skuRows.reduce((a, r) => a + r.annual_fee_usd, 0);
  const totalWeightLb = evaluation.skuRows.reduce((a, r) => a + r.total_weight_lb, 0);
  const blendedRate = totalWeightLb > 0 ? totalAnnualFee / totalWeightLb : 0;

  const stateChartOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 56, top: 16, bottom: 24, containLabel: true },
      xAxis: {
        type: "value",
        splitNumber: 4,
        axisLabel: {
          hideOverlap: true,
          formatter: (val: number) => (val === 0 ? "$0" : `$${(val / 1000).toFixed(0)}K`),
        },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: evaluation.jurisdictionTotals.map(
          (j) => SHORT_JURISDICTION_LABELS[j.key] ?? j.label
        ),
        axisLabel: { fontSize: 11 },
      },
      series: [
        {
          name: "Estimated Annual EPR Liability",
          type: "bar",
          label: {
            show: true,
            position: "right",
            fontSize: 11,
            formatter: (p: { value: number }) => formatCompactCurrency(p.value),
          },
          data: evaluation.jurisdictionTotals.map((j) => ({
            value: Math.round(j.total_fee_usd),
            itemStyle: {
              color: j.key === jurisdiction ? "#0F766E" : "#94A3B8",
              borderRadius: [0, 2, 2, 0],
            },
          })),
        },
      ],
    }),
    [evaluation.jurisdictionTotals, jurisdiction]
  );

  const handleFileChange = async (file: File | undefined) => {
    if (!file) return;
    const text = await file.text();
    setFileName(file.name);
    setCsvText(text);
  };

  return (
    <div className="space-y-5">
      <div className="pb-4 border-b border-slate-200 space-y-3">
        <div className="grid grid-cols-1 md:grid-cols-3 gap-4 items-end">
          <Select
            label="Primary Display Schedule"
            value={jurisdiction}
            onValueChange={setJurisdiction}
            options={Object.values(eprConfig.schedules).map((s) => ({
              value: s.key,
              label: s.label,
            }))}
          />
          <div className="flex items-center justify-between gap-2 pb-1">
            <span className="text-xs font-medium text-slate-700">Apply Eco-Modulation</span>
            <Switch checked={applyEcoMod} onCheckedChange={setApplyEcoMod} />
          </div>
          <div className="flex flex-wrap gap-2 md:justify-end">
            <input
              ref={fileInputRef}
              type="file"
              accept=".csv,text/csv"
              className="hidden"
              onChange={(e) => void handleFileChange(e.target.files?.[0])}
            />
            <Button size="sm" onClick={() => fileInputRef.current?.click()}>
              <Upload className="h-3.5 w-3.5" /> Upload CSV
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                setCsvText(SAMPLE_BOM_CSV);
                setFileName("sample_packaging_bom.csv");
              }}
            >
              Sample
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={() =>
                triggerFileDownload("ecometrics_bom_template.csv", SAMPLE_BOM_CSV, "text/csv;charset=utf-8;")
              }
            >
              <Download className="h-3.5 w-3.5" /> Template
            </Button>
          </div>
        </div>
        <p className="text-[11px] text-slate-500">
          Parsed locally in your browser. Nothing is uploaded.
        </p>

        {parsed.errors.length > 0 && (
          <div
            role="alert"
            className="rounded-md border border-red-200 bg-red-50 p-3 text-xs text-red-800 space-y-1"
          >
            <div className="font-semibold">CSV validation issues ({fileName}):</div>
            {parsed.errors.map((err) => (
              <div key={err}>{err}</div>
            ))}
          </div>
        )}
      </div>

      <MetricStrip
        items={[
          { label: "Valid SKUs", value: `${evaluation.skuRows.length}`, detail: fileName },
          {
            label: "Annual Packaging Weight",
            value: formatCompactNumber(totalWeightLb, " lb"),
            detail: "Covered annual volume",
          },
          {
            label: "Annual EPR Liability",
            value: formatCompactCurrency(totalAnnualFee),
            detail: `Blended $${blendedRate.toFixed(3)} / lb`,
            tone: "amber",
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-5 gap-5">
        <Card className="lg:col-span-2">
          <CardHeader>
            <CardTitle>
              {(() => {
                const sortedStates = [...evaluation.jurisdictionTotals]
                  .filter((j) => j.key !== "washington_2027_early")
                  .sort((a, b) => b.total_fee_usd - a.total_fee_usd);
                const top = sortedStates[0];
                const low = sortedStates[sortedStates.length - 1];
                if (top && low && low.total_fee_usd > 0 && top.key !== low.key) {
                  const spread = ((top.total_fee_usd - low.total_fee_usd) / low.total_fee_usd) * 100;
                  return `${SHORT_JURISDICTION_LABELS[top.key] ?? top.label} (${formatCompactCurrency(top.total_fee_usd)}) costs ${spread.toFixed(0)}% more than ${SHORT_JURISDICTION_LABELS[low.key] ?? low.label}`;
                }
                return "Cross-State EPR Cost Comparison";
              })()}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <EChart option={stateChartOption} height={290} ariaLabel="Cross-state custom BOM EPR fee chart" />
          </CardContent>
        </Card>

        <Card className="lg:col-span-3">
          <CardHeader className="flex flex-row items-center justify-between">
            <CardTitle>
              {(() => {
                const topSku = [...evaluation.skuRows].sort((a, b) => b.annual_fee_usd - a.annual_fee_usd)[0];
                if (topSku && totalAnnualFee > 0) {
                  const pct = (topSku.annual_fee_usd / totalAnnualFee) * 100;
                  return `${topSku.sku} drives ${pct.toFixed(0)}% of annual BOM liability`;
                }
                return "SKU-Level Liability Breakdown";
              })()}
            </CardTitle>
            <Button
              variant="outline"
              size="sm"
              disabled={evaluation.skuRows.length === 0}
              onClick={() =>
                triggerFileDownload(
                  `ecometrics_bom_epr_${jurisdiction}.csv`,
                  objectsToCsv(evaluation.skuRows as unknown as Record<string, unknown>[]),
                  "text/csv;charset=utf-8;"
                )
              }
            >
              <Download className="h-3.5 w-3.5" /> Export Results
            </Button>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>SKU</TableHead>
                  <TableHead>Category</TableHead>
                  <TableHead className="text-right">Total lb</TableHead>
                  <TableHead className="text-right">Eff. $/lb</TableHead>
                  <TableHead className="text-right">Annual Fee</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {evaluation.skuRows.map((row) => (
                  <TableRow key={row.sku}>
                    <TableCell className="font-medium">{row.sku}</TableCell>
                    <TableCell>{row.product_line}</TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {formatCompactNumber(row.total_weight_lb, " lb")}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular">
                      {row.effective_rate_per_lb < 0
                        ? `-$${Math.abs(row.effective_rate_per_lb).toFixed(3)}`
                        : `$${row.effective_rate_per_lb.toFixed(3)}`}
                    </TableCell>
                    <TableCell className="text-right font-mono-tabular font-semibold">
                      {formatCurrency(row.annual_fee_usd)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
