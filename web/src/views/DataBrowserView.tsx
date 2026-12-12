import { useMemo, useState } from "react";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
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
import type { CatalogData } from "@/lib/types";

interface DataBrowserViewProps {
  catalog: CatalogData;
}

export function DataBrowserView({ catalog }: DataBrowserViewProps) {
  const [selectedName, setSelectedName] = useState(
    catalog.tables.find((t) => t.name === "fact_financial_monthly")?.name ??
      catalog.tables[0]?.name ??
      ""
  );
  const [search, setSearch] = useState("");

  const table = useMemo(
    () => catalog.tables.find((t) => t.name === selectedName) ?? catalog.tables[0],
    [catalog, selectedName]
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

  if (!table) return null;

  const sampleKeys = table.sample_rows[0] ? Object.keys(table.sample_rows[0]).slice(0, 8) : [];

  return (
    <div className="space-y-4">
      <div className="flex flex-col sm:flex-row sm:items-end sm:justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-900">dbt / DuckDB Catalog</h1>
          <p className="mt-1 text-xs text-slate-600">
            Schema inspection, column null rates, and sample records exported from {catalog.database}.
          </p>
        </div>
        <div className="grid grid-cols-2 gap-2 w-full sm:w-[420px]">
          <Select
            label="Select Warehouse Table"
            value={table.name}
            onValueChange={setSelectedName}
            options={catalog.tables.map((t) => ({
              value: t.name,
              label: `${t.name} (${t.row_count.toLocaleString()} rows)`,
            }))}
          />
          <Input
            label="Search Columns"
            placeholder="e.g. margin, co2, pct..."
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <KpiCard label="Rows in Table" value={formatCompactNumber(table.row_count)} delta={`${catalog.table_count} total tables`} />
        <KpiCard label="Columns" value={`${table.column_count}`} delta={`${filteredCols.length} shown`} />
        <KpiCard label="Data Completeness" value={formatPct(completeness, 2)} delta="Non-null cell ratio" tone="positive" />
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Schema &amp; Null-Rate Profile ({table.name})</CardTitle>
          <CardDescription>Showing {filteredCols.length} of {table.column_count} columns</CardDescription>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Column</TableHead>
                <TableHead>DuckDB Type</TableHead>
                <TableHead className="text-right">Null Count</TableHead>
                <TableHead className="text-right">Null %</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {filteredCols.slice(0, 25).map((col) => (
                <TableRow key={col.name}>
                  <TableCell className="font-mono-tabular font-medium">{col.name}</TableCell>
                  <TableCell className="font-mono-tabular text-slate-500">{col.type}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{col.null_count}</TableCell>
                  <TableCell className="text-right font-mono-tabular">{col.null_pct.toFixed(2)}%</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {sampleKeys.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>Sample Rows (first {table.sample_rows.length}, first 8 columns)</CardTitle>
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
                      <TableCell key={k} className="font-mono-tabular">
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
  );
}
