import { useMemo, useRef, useState } from "react";
import { Download, FileSpreadsheet, ShieldCheck, Upload } from "lucide-react";
import { EChart } from "@/components/charts/EChart";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { KpiCard } from "@/components/ui/kpi-card";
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
  oregon_2026: "Oregon CAA",
  colorado_2026: "Colorado CAA",
  california_sb54_est: "CA SB 54",
  multi_state_us_mix: "US Multi-State",
};

export function CustomBomTab({ eprConfig }: CustomBomTabProps) {
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const [csvText, setCsvText] = useState<string>(SAMPLE_BOM_CSV);
  const [fileName, setFileName] = useState<string>("sample_packaging_bom.csv");
  const [jurisdiction, setJurisdiction] = useState<string>("california_sb54_est");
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
      grid: { left: 102, right: 64, top: 16, bottom: 24 },
      xAxis: {
        type: "value",
        axisLabel: { formatter: (val: number) => `$${(val / 1000).toFixed(0)}K` },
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
              color: j.key === jurisdiction ? "#0F766E" : "#64748B",
              borderRadius: [0, 3, 3, 0],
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
    <div className="space-y-4">
      <Card>
        <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <CardTitle className="flex items-center gap-2">
              <FileSpreadsheet className="h-4 w-4 text-teal-700" />
              Client-Side SKU BOM Analyzer
            </CardTitle>
            <CardDescription>
              Upload your own SKU Bill of Materials CSV to calculate multi-state EPR obligations instantly.
            </CardDescription>
          </div>
          <Badge variant="forest">
            <ShieldCheck className="h-3 w-3" /> Processed 100% in browser · Zero upload
          </Badge>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="grid grid-cols-1 md:grid-cols-3 gap-3 items-end">
            <Select
              label="Primary Display Schedule"
              value={jurisdiction}
              onValueChange={setJurisdiction}
              options={Object.values(eprConfig.schedules).map((s) => ({
                value: s.key,
                label: s.label,
              }))}
            />
            <div className="flex items-center justify-between rounded-md border border-slate-200 px-3 py-2">
              <span className="text-xs font-medium text-slate-800">Apply Eco-Modulation</span>
              <Switch checked={applyEcoMod} onCheckedChange={setApplyEcoMod} />
            </div>
            <div className="flex flex-wrap gap-2">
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
                Load Sample BOM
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
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <KpiCard label="Valid BOM SKUs" value={`${evaluation.skuRows.length}`} delta={fileName} />
        <KpiCard
          label="Total Annual Packaging Weight"
          value={formatCompactNumber(totalWeightLb, " lb")}
          delta="Covered annual volume"
        />
        <KpiCard
          label="Estimated Annual EPR Liability"
          value={formatCompactCurrency(totalAnnualFee)}
          delta={`Blended $${blendedRate.toFixed(3)} / lb`}
          tone="amber"
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-5 gap-4">
        <Card className="lg:col-span-2">
          <CardHeader>
            <CardTitle>Cross-State EPR Cost Comparison</CardTitle>
          </CardHeader>
          <CardContent>
            <EChart option={stateChartOption} height={290} ariaLabel="Cross-state custom BOM EPR fee chart" />
          </CardContent>
        </Card>

        <Card className="lg:col-span-3">
          <CardHeader className="flex flex-row items-center justify-between">
            <CardTitle>SKU-Level Liability Breakdown</CardTitle>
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
                      ${row.effective_rate_per_lb.toFixed(3)}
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
