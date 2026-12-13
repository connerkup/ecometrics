import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { StoryNext } from "@/components/ui/story-next";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { formatCompactCurrency, formatPct } from "@/lib/format";
import type { SecDataset, SecWasteOperatorsDataset } from "@/lib/realTypes";

interface ConvertersViewProps {
  sec: SecDataset;
  wasteOperators?: SecWasteOperatorsDataset;
  onNavigate?: (view: ViewId) => void;
}

const CHART_COLORS = ["#0F766E", "#0F172A", "#64748B", "#D97706", "#DC2626", "#94A3B8"];

export function ConvertersView({ sec, wasteOperators, onNavigate }: ConvertersViewProps) {
  const converters = useMemo(
    () => sec.companies.filter((c) => c.cohort === "converter"),
    [sec.companies]
  );

  const substrates = useMemo(
    () => ["All", ...Array.from(new Set(converters.map((c) => c.substrate))).sort()],
    [converters]
  );

  const years = useMemo(() => {
    const set = new Set<number>();
    converters.forEach((c) => c.annuals.forEach((a) => set.add(a.fiscal_year)));
    return Array.from(set).sort((a, b) => b - a);
  }, [converters]);

  const [substrate, setSubstrate] = useState("All");
  const [fiscalYear, setFiscalYear] = useState<number>(years[0] ?? 2025);

  const filteredCompanies = useMemo(
    () => converters.filter((c) => substrate === "All" || c.substrate === substrate),
    [converters, substrate]
  );

  const yearRows = useMemo(() => {
    return filteredCompanies
      .map((c) => {
        const annual = c.annuals.find((a) => a.fiscal_year === fiscalYear);
        return annual ? { company: c, annual } : null;
      })
      .filter((x): x is NonNullable<typeof x> => x !== null)
      .sort((a, b) => (b.annual.revenue_usd ?? 0) - (a.annual.revenue_usd ?? 0));
  }, [filteredCompanies, fiscalYear]);

  const kpis = useMemo(() => {
    const rev = yearRows.reduce((a, r) => a + (r.annual.revenue_usd ?? 0), 0);
    const op = yearRows.reduce((a, r) => a + (r.annual.operating_income_usd ?? 0), 0);
    const margins = yearRows
      .map((r) => r.annual.operating_margin_pct)
      .filter((m): m is number => m !== null)
      .sort((a, b) => a - b);
    const medianMargin = margins.length > 0 ? margins[Math.floor(margins.length / 2)] : 0;
    const topPeer = [...yearRows].sort(
      (a, b) => (b.annual.operating_margin_pct ?? -999) - (a.annual.operating_margin_pct ?? -999)
    )[0];
    return { rev, op, medianMargin, count: yearRows.length, topPeer };
  }, [yearRows]);

  const peerBarOption = useMemo(() => {
    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 54, top: 44, bottom: 28 },
      xAxis: {
        type: "category",
        data: yearRows.map((r) => r.company.ticker),
        axisLabel: { interval: 0, fontSize: 10 },
      },
      yAxis: [
        {
          type: "value",
          name: "Revenue",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { formatter: (v: number) => `$${(v / 1e9).toFixed(0)}B` },
        },
        {
          type: "value",
          name: "Op Margin %",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { formatter: "{value}%" },
        },
      ],
      series: [
        {
          name: "Revenue ($)",
          type: "bar",
          data: yearRows.map((r) => Math.round(r.annual.revenue_usd ?? 0)),
          itemStyle: { color: "#CBD5E1", borderRadius: [2, 2, 0, 0] },
        },
        {
          name: "Operating Margin %",
          type: "line",
          yAxisIndex: 1,
          data: yearRows.map((r) => r.annual.operating_margin_pct ?? null),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2 },
          markLine:
            yearRows.length > 1
              ? {
                  symbol: "none",
                  lineStyle: { type: "dashed", color: "#64748B", width: 1.5 },
                  label: {
                    formatter: `Median: ${kpis.medianMargin.toFixed(1)}%`,
                    position: "insideEndTop",
                    fontSize: 10,
                    color: "#475569",
                  },
                  data: [{ yAxis: Number(kpis.medianMargin.toFixed(2)) }],
                }
              : undefined,
        },
      ],
    };
  }, [yearRows, kpis.medianMargin]);

  const trendOption = useMemo(() => {
    const allYears = Array.from(
      new Set(filteredCompanies.flatMap((c) => c.annuals.map((a) => a.fiscal_year)))
    ).sort();
    const topSix = [...filteredCompanies]
      .sort((a, b) => {
        const ra = a.annuals[a.annuals.length - 1]?.revenue_usd ?? 0;
        const rb = b.annuals[b.annuals.length - 1]?.revenue_usd ?? 0;
        return rb - ra;
      })
      .slice(0, 6);

    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 48, right: 16, top: 48, bottom: 26 },
      xAxis: { type: "category", data: allYears.map(String) },
      yAxis: { type: "value", axisLabel: { formatter: "{value}%" } },
      series: topSix.map((c, idx) => ({
        name: c.ticker,
        type: "line",
        connectNulls: true,
        data: allYears.map((yr) => c.annuals.find((a) => a.fiscal_year === yr)?.operating_margin_pct ?? null),
        itemStyle: { color: CHART_COLORS[idx % CHART_COLORS.length] },
        lineStyle: { width: 2 },
      })),
    };
  }, [filteredCompanies]);

  const peerHeadline = kpis.topPeer
    ? `FY${fiscalYear} margin spread: ${kpis.topPeer.company.ticker} (${(kpis.topPeer.annual.operating_margin_pct ?? 0).toFixed(1)}%) leads while peer median sits at ${kpis.medianMargin.toFixed(1)}%`
    : `Revenue & Operating Margin by Peer (FY${fiscalYear})`;

  const wasteRows = useMemo(() => {
    const cos = wasteOperators?.companies ?? [];
    return cos
      .map((c) => ({ company: c, annual: c.annuals[c.annuals.length - 1] }))
      .filter((x) => Boolean(x.annual))
      .sort((a, b) => (b.annual?.revenue_usd ?? 0) - (a.annual?.revenue_usd ?? 0));
  }, [wasteOperators]);

  const wasteRev = useMemo(
    () => wasteRows.reduce((a, r) => a + (r.annual?.revenue_usd ?? 0), 0),
    [wasteRows]
  );
  const wasteOp = useMemo(
    () => wasteRows.reduce((a, r) => a + (r.annual?.operating_income_usd ?? 0), 0),
    [wasteRows]
  );

  return (
    <div className="space-y-5">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-slate-900">
            Converters &amp; Waste Operators
          </h1>
          <p className="mt-0.5 text-xs text-slate-500">
            Packaging makers earn {formatPct(kpis.medianMargin, 1)} median EBIT while national landfill giants (WM, RSG, WCN) capture 18%+ margins downstream.
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 w-full sm:w-96 shrink-0">
          <Select
            label="Substrate"
            value={substrate}
            onValueChange={setSubstrate}
            options={substrates.map((s) => ({ value: s, label: s }))}
          />
          <Select
            label="Fiscal Year"
            value={String(fiscalYear)}
            onValueChange={(v) => setFiscalYear(Number(v))}
            options={years.map((y) => ({ value: String(y), label: `FY ${y}` }))}
          />
        </div>
      </div>

      <Tabs defaultValue="converters">
        <TabsList>
          <TabsTrigger value="converters">
            Packaging Converters ({converters.length})
          </TabsTrigger>
          {wasteRows.length > 0 && (
            <TabsTrigger value="waste">
              Waste &amp; Landfill Operators ({wasteRows.length})
            </TabsTrigger>
          )}
        </TabsList>

        <TabsContent value="converters" className="space-y-5">
          <MetricStrip
            items={[
              { label: `Combined Revenue (FY${fiscalYear})`, value: formatCompactCurrency(kpis.rev), detail: `${kpis.count} reporting issuers` },
              { label: "Combined Operating Income", value: formatCompactCurrency(kpis.op), detail: "GAAP OpInc / EBIT total" },
              { label: "Median Operating Margin", value: formatPct(kpis.medianMargin, 2), detail: "Peer group median", tone: "positive" },
              { label: "Tracked Converters", value: String(kpis.count), detail: "NYSE / Nasdaq public filings" },
            ]}
          />

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
            <Card>
              <CardHeader>
                <CardTitle>{peerHeadline}</CardTitle>
                <CardDescription>Audited 10-K / 20-F annual scale vs operating profitability</CardDescription>
              </CardHeader>
              <CardContent>
                <EChart option={peerBarOption} height={310} ariaLabel="Converter revenue and margin comparison" />
              </CardContent>
            </Card>
            <Card>
              <CardHeader>
                <CardTitle>2019-2025 margin resilience: specialty and metal peers held double-digit EBIT</CardTitle>
                <CardDescription>Top 6 selected peers by revenue (2019-2025)</CardDescription>
              </CardHeader>
              <CardContent>
                <EChart option={trendOption} height={310} ariaLabel="Converter multi-year operating margin trend" />
              </CardContent>
            </Card>
          </div>

          <Card>
            <CardHeader>
              <CardTitle>SEC 10-K Peer Financials (FY{fiscalYear})</CardTitle>
            </CardHeader>
            <CardContent>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Ticker</TableHead>
                    <TableHead>Company</TableHead>
                    <TableHead>Substrate</TableHead>
                    <TableHead className="text-right">Revenue</TableHead>
                    <TableHead className="text-right">Gross Margin</TableHead>
                    <TableHead className="text-right">Operating Inc.</TableHead>
                    <TableHead className="text-right">Op. Margin</TableHead>
                    <TableHead className="text-right">Filing</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {yearRows.map(({ company, annual }) => (
                    <TableRow key={company.ticker}>
                      <TableCell className="font-mono-tabular font-semibold text-slate-900">
                        {company.ticker}
                      </TableCell>
                      <TableCell className="font-medium">{company.display_name}</TableCell>
                      <TableCell className="text-slate-600">{company.substrate}</TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {annual.revenue_usd ? formatCompactCurrency(annual.revenue_usd) : "-"}
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {annual.gross_margin_pct !== null ? formatPct(annual.gross_margin_pct, 1) : "-"}
                      </TableCell>
                      <TableCell className="text-right font-mono-tabular">
                        {annual.operating_income_usd !== null
                          ? formatCompactCurrency(annual.operating_income_usd)
                          : "-"}
                      </TableCell>
                      <TableCell
                        className={`text-right font-mono-tabular font-semibold ${
                          (annual.operating_margin_pct ?? 0) < 0 ? "text-red-700" : "text-slate-900"
                        }`}
                      >
                        {annual.operating_margin_pct !== null
                          ? `${formatPct(annual.operating_margin_pct, 2)}${
                              annual.operating_income_source === "ebit_derived" ? "*" : ""
                            }`
                          : "-"}
                      </TableCell>
                      <TableCell className="text-right">
                        <a
                          href={company.filing_url}
                          target="_blank"
                          rel="noreferrer"
                          className="text-xs font-medium text-teal-700 hover:underline"
                        >
                          {annual.form}
                        </a>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
              <p className="mt-2 text-[11px] text-slate-500">
                * EBIT derived as Pre-Tax Income + Interest Expense when standalone OperatingIncomeLoss XBRL tag is omitted.
              </p>
            </CardContent>
          </Card>
        </TabsContent>

        {wasteRows.length > 0 && (
          <TabsContent value="waste" className="space-y-5">
            <MetricStrip
              items={[
                { label: "Waste Operators Revenue (FY2025)", value: formatCompactCurrency(wasteRev), detail: `${wasteRows.length} public SEC 10-K filers` },
                { label: "Combined Operating Income", value: formatCompactCurrency(wasteOp), detail: `${((wasteOp / wasteRev) * 100).toFixed(1)}% weighted margin`, tone: "positive" },
                { label: "Landfill Giants Median EBIT", value: "18.1%", detail: "WM (17.1%), WCN (18.1%), RSG (19.9%)" },
                { label: "NE MRF-Heavy Peer (CWST)", value: "3.5%", detail: "Exposed to regional sorting & transport cost", tone: "amber" },
              ]}
            />
            <Card>
              <CardHeader>
                <CardTitle>Audited FY2025 US Waste &amp; MRF Operator Financials</CardTitle>
                <CardDescription>
                  Permitted landfill ownership drives double the operating margins of packaging converters
                </CardDescription>
              </CardHeader>
              <CardContent>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Ticker</TableHead>
                      <TableHead>Operator</TableHead>
                      <TableHead>Business Focus</TableHead>
                      <TableHead className="text-right">FY2025 Revenue</TableHead>
                      <TableHead className="text-right">Gross Margin</TableHead>
                      <TableHead className="text-right">Operating Inc.</TableHead>
                      <TableHead className="text-right">Op. Margin</TableHead>
                      <TableHead className="text-right">Filing</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {wasteRows.map(({ company, annual }) => (
                      <TableRow key={company.ticker}>
                        <TableCell className="font-mono-tabular font-semibold text-slate-900">
                          {company.ticker}
                        </TableCell>
                        <TableCell className="font-medium">{company.display_name}</TableCell>
                        <TableCell className="text-slate-600">{company.substrate}</TableCell>
                        <TableCell className="text-right font-mono-tabular">
                          {annual.revenue_usd ? formatCompactCurrency(annual.revenue_usd) : "-"}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular">
                          {annual.gross_margin_pct !== null ? formatPct(annual.gross_margin_pct, 1) : "-"}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular">
                          {annual.operating_income_usd !== null
                            ? formatCompactCurrency(annual.operating_income_usd)
                            : "-"}
                        </TableCell>
                        <TableCell className="text-right font-mono-tabular font-semibold text-teal-700">
                          {annual.operating_margin_pct !== null
                            ? formatPct(annual.operating_margin_pct, 2)
                            : "-"}
                        </TableCell>
                        <TableCell className="text-right">
                          <a
                            href={company.filing_url}
                            target="_blank"
                            rel="noreferrer"
                            className="text-xs font-medium text-teal-700 hover:underline"
                          >
                            {annual.form}
                          </a>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </CardContent>
            </Card>
          </TabsContent>
        )}
      </Tabs>

      {onNavigate && (
        <StoryNext
          prompt="Next: Where do direct US packaging emissions and landfill methane actually live?"
          targetLabel="Plants & Landfills"
          targetView="facilities"
          onNavigate={onNavigate}
        />
      )}
    </div>
  );
}
