import { useMemo, useState } from "react";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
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
import { formatCompactNumber, formatPct } from "@/lib/format";
import type { ResinEprRatesConfig, SourcesCatalog } from "@/lib/realTypes";

interface SourcesViewProps {
  catalog: SourcesCatalog;
  resinRates: ResinEprRatesConfig;
}

export function SourcesView({ catalog, resinRates }: SourcesViewProps) {
  const [selectedName, setSelectedName] = useState(
    catalog.tables[0]?.name ?? ""
  );
  const [search, setSearch] = useState("");

  const table = useMemo(
    () => catalog.tables.find((t) => t.name === selectedName) ?? catalog.tables[0],
    [catalog.tables, selectedName]
  );

  const completeness = useMemo(() => {
    if (!table || table.row_count === 0 || table.column_count === 0) return 100;
    const totalNulls = table.columns.reduce((a, c) => a + c.null_count, 0);
    const totalCells = table.row_count * table.column_count;
    return ((totalCells - totalNulls) / totalCells) * 100;
  }, [table]);

  const filteredCols = useMemo(() => {
    if (!table) return [];
    const q = search.trim().toLowerCase();
    if (!q) return table.columns;
    return table.columns.filter(
      (c) => c.name.toLowerCase().includes(q) || c.type.toLowerCase().includes(q)
    );
  }, [table, search]);

  const sampleKeys =
    table && table.sample_rows[0] ? Object.keys(table.sample_rows[0]).slice(0, 7) : [];

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">Data &amp; Sources</h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Every figure separates audited corporate/EPA disclosures from explicit, user-editable model assumptions.
        </p>
      </div>

      <Card>
        <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <CardTitle>Audited vs. Modeled Boundary</CardTitle>
            <CardDescription>
              Refreshed across {catalog.sources.length} public feeds into a {catalog.table_count}-table DuckDB warehouse ({catalog.generated_at_utc})
            </CardDescription>
          </div>
          <a
            href="/paper/Kupferberg_2026_US_Packaging_Political_Economy.pdf"
            target="_blank"
            rel="noreferrer"
            className="text-xs font-medium text-teal-700 hover:text-teal-900 underline underline-offset-2 shrink-0"
          >
            Working Paper (PDF)
          </a>
        </CardHeader>
        <CardContent className="text-xs text-slate-600 space-y-2 leading-relaxed">
          <p>
            <span className="font-semibold text-slate-900">Directly observed filings &amp; federal APIs:</span>{" "}
            SEC EDGAR 10-K/20-F XBRL annual USD financials across converters, CPGs, and public waste operators; Ellen MacArthur Foundation Global Commitment 2026 plastic tonnage, PCR %, D4R %, and 17-resin portfolio mix (<code className="font-mono-tabular text-[11px] text-slate-800">2018-2025</code>); US EPA GHGRP Scope 1 emissions across {catalog.tables.find((t) => t.name === "epa_ghgrp_facilities")?.row_count ?? 305} active plants (71 zero-emission inactive facilities excluded) and 1,333 municipal landfills (<code className="font-mono-tabular text-[11px] text-slate-800">2019-2023</code>); US EPA SMM Containers &amp; Packaging fate (<code className="font-mono-tabular text-[11px] text-slate-800">1960-2018</code>) and official WARM v16 workbook factors; EPA Nov 2023 SC-GHG (1.5%, 2.0%, and 2.5% Ramsey discount rates updated from 2020 USD to 2025 USD via EPA-standard BEA/World Bank GDP implicit price deflator); plus World Bank, Our World in Data, US BLS PPI/CPI (<code className="font-mono-tabular text-[11px] text-slate-800">2006-2025</code>), and US Census 2024 state populations.
          </p>
          <p>
            <span className="font-semibold text-slate-900">Explicit model parameters:</span>{" "}
            EMF discloses global plastic footprints, so the CPG EPR simulator exposes a user-controlled{" "}
            <span className="font-medium text-slate-900">Modeled US / Covered Share</span> slider (default 30%) and maps the 17 disclosed resin categories onto 6 public US EPR fee tiers ({resinRates.source_note}). Where XBRL omits <code className="font-mono-tabular text-[11px] text-slate-800">OperatingIncomeLoss</code>, GAAP EBIT (<code className="font-mono-tabular text-[11px] text-slate-800">Pre-Tax Income + Interest Expense</code>) is computed and flagged (<code className="font-mono-tabular text-[11px] text-slate-800">*</code>).
          </p>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Public Data Feeds</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Source</TableHead>
                <TableHead>Scope</TableHead>
                <TableHead className="text-right">Period</TableHead>
                <TableHead className="text-right">Records</TableHead>
                <TableHead className="text-right">Endpoint / Portal</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {catalog.sources.map((s) => (
                <TableRow key={s.id}>
                  <TableCell className="font-medium text-slate-900 whitespace-normal max-w-[220px]">
                    {s.name}
                  </TableCell>
                  <TableCell className="text-slate-600 whitespace-normal max-w-[400px]">
                    {s.scope}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">{s.period}</TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {s.record_count.toLocaleString()}
                  </TableCell>
                  <TableCell className="text-right space-x-3">
                    <a
                      href={s.url}
                      target="_blank"
                      rel="noreferrer"
                      className="text-xs font-medium text-teal-700 hover:underline"
                    >
                      Feed
                    </a>
                    <a
                      href={s.portal_url}
                      target="_blank"
                      rel="noreferrer"
                      className="text-xs font-medium text-slate-700 hover:underline"
                    >
                      Portal
                    </a>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {table && (
        <>
          <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3 pt-2">
            <div>
              <h2 className="text-sm font-semibold text-slate-900">Warehouse Table Explorer ({catalog.database})</h2>
              <p className="text-xs text-slate-500">Schema profile and sample records</p>
            </div>
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2 w-full sm:w-[480px]">
              <Select
                label="Warehouse Table"
                value={table.name}
                onValueChange={setSelectedName}
                options={catalog.tables.map((t) => ({
                  value: t.name,
                  label: `${t.name} (${t.row_count.toLocaleString()})`,
                }))}
              />
              <Input
                label="Filter Columns"
                placeholder="e.g. fossil, pcr, margin..."
                value={search}
                onChange={(e) => setSearch(e.target.value)}
              />
            </div>
          </div>

          <MetricStrip
            items={[
              { label: "Rows in Table", value: formatCompactNumber(table.row_count), detail: `${catalog.table_count} normalized tables` },
              { label: "Columns", value: String(table.column_count), detail: `${filteredCols.length} matching filter` },
              { label: "Non-Null Cell Ratio", value: formatPct(completeness, 2), detail: "Real field completeness", tone: "positive" },
            ]}
          />

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
            <Card>
              <CardHeader>
                <CardTitle>Schema &amp; Null Profile ({table.name})</CardTitle>
              </CardHeader>
              <CardContent>
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Column</TableHead>
                      <TableHead>DuckDB Type</TableHead>
                      <TableHead className="text-right">Nulls</TableHead>
                      <TableHead className="text-right">Null %</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {filteredCols.map((col) => (
                      <TableRow key={col.name}>
                        <TableCell className="font-mono-tabular font-medium">{col.name}</TableCell>
                        <TableCell className="font-mono-tabular text-slate-500">{col.type}</TableCell>
                        <TableCell className="text-right font-mono-tabular">{col.null_count}</TableCell>
                        <TableCell className="text-right font-mono-tabular">{col.null_pct.toFixed(1)}%</TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </CardContent>
            </Card>

            {sampleKeys.length > 0 && (
              <Card>
                <CardHeader>
                  <CardTitle>Sample Rows (first {table.sample_rows.length})</CardTitle>
                </CardHeader>
                <CardContent>
                  <Table>
                    <TableHeader>
                      <TableRow>
                        {sampleKeys.map((k) => (
                          <TableHead key={k}>{k}</TableHead>
                        ))}
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {table.sample_rows.map((row, idx) => (
                        <TableRow key={idx}>
                          {sampleKeys.map((k) => (
                            <TableCell key={k} className="font-mono-tabular text-xs">
                              {row[k] === null || row[k] === undefined ? "-" : String(row[k])}
                            </TableCell>
                          ))}
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </CardContent>
              </Card>
            )}
          </div>
        </>
      )}
    </div>
  );
}
