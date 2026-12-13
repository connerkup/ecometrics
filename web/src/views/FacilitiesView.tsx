import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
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
import { formatCompactNumber } from "@/lib/format";
import type { EpaDataset } from "@/lib/realTypes";

interface FacilitiesViewProps {
  epa: EpaDataset;
}

const SECTOR_COLORS = ["#0F766E", "#0F172A", "#64748B", "#D97706", "#DC2626", "#94A3B8"];

export function FacilitiesView({ epa }: FacilitiesViewProps) {
  const sectors = useMemo(
    () => ["All", ...Array.from(new Set(epa.facilities.map((f) => f.sector_label))).sort()],
    [epa.facilities]
  );
  const states = useMemo(
    () => ["All", ...Array.from(new Set(epa.facilities.map((f) => f.state))).sort()],
    [epa.facilities]
  );
  const converterTickers = useMemo(() => {
    const t = Array.from(
      new Set(
        epa.facilities
          .map((f) => f.converter_ticker)
          .filter((x): x is string => Boolean(x))
      )
    ).sort();
    return ["All", "Public Converters Only", ...t];
  }, [epa.facilities]);

  const [sector, setSector] = useState("All");
  const [stateCode, setStateCode] = useState("All");
  const [tickerFilter, setTickerFilter] = useState("All");
  const [includeBiogenic, setIncludeBiogenic] = useState(false);
  const [search, setSearch] = useState("");
  const [limit, setLimit] = useState(30);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return epa.facilities.filter((f) => {
      if (sector !== "All" && f.sector_label !== sector) return false;
      if (stateCode !== "All" && f.state !== stateCode) return false;
      if (tickerFilter === "Public Converters Only" && !f.converter_ticker) return false;
      if (
        tickerFilter !== "All" &&
        tickerFilter !== "Public Converters Only" &&
        f.converter_ticker !== tickerFilter
      ) {
        return false;
      }
      if (!q) return true;
      return (
        f.facility_name.toLowerCase().includes(q) ||
        f.parent_company.toLowerCase().includes(q) ||
        f.city.toLowerCase().includes(q) ||
        (f.converter_ticker ?? "").toLowerCase().includes(q)
      );
    });
  }, [epa.facilities, sector, stateCode, tickerFilter, search]);

  const metrics = useMemo(() => {
    const fossil = filtered.reduce((a, f) => a + f.fossil_co2e_mt, 0);
    const bio = filtered.reduce((a, f) => a + f.biogenic_co2_mt, 0);
    const statesCount = new Set(filtered.map((f) => f.state)).size;
    return { count: filtered.length, fossil, bio, statesCount };
  }, [filtered]);

  const sectorTrendOption = useMemo(() => {
    const years = Array.from(new Set(epa.yearly_by_sector.map((r) => r.year))).sort();
    const secNames = Array.from(
      new Set(
        epa.yearly_by_sector
          .map((r) => r.sector_label)
          .filter((s) => sector === "All" || s === sector)
      )
    ).sort();

    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 10 } },
      grid: { left: 16, right: 16, top: 88, bottom: 26, containLabel: true },
      xAxis: { type: "category", data: years.map(String) },
      yAxis: {
        type: "value",
        name: includeBiogenic ? "Total MT" : "Fossil MT",
        nameGap: 14,
        nameTextStyle: { fontSize: 10 },
        axisLabel: { formatter: (v: number) => (v === 0 ? "0" : `${(v / 1_000_000).toFixed(0)}M`) },
      },
      series: secNames.map((sName, idx) => ({
        name: sName,
        type: "line",
        data: years.map((yr) => {
          const row = epa.yearly_by_sector.find((r) => r.year === yr && r.sector_label === sName);
          if (!row) return 0;
          return Math.round(row.fossil_co2e_mt + (includeBiogenic ? row.biogenic_co2_mt : 0));
        }),
        itemStyle: { color: SECTOR_COLORS[idx % SECTOR_COLORS.length] },
        lineStyle: { width: 2 },
      })),
    };
  }, [epa.yearly_by_sector, sector, includeBiogenic]);

  const topFacilitiesOption = useMemo(() => {
    const sorted = [...filtered]
      .sort(
        (a, b) =>
          b.fossil_co2e_mt +
          (includeBiogenic ? b.biogenic_co2_mt : 0) -
          (a.fossil_co2e_mt + (includeBiogenic ? a.biogenic_co2_mt : 0))
      )
      .slice(0, 12);

    return {
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      grid: { left: 12, right: 20, top: 16, bottom: 26, containLabel: true },
      xAxis: {
        type: "value",
        splitNumber: 4,
        axisLabel: {
          hideOverlap: true,
          formatter: (v: number) => (v === 0 ? "0" : `${(v / 1000).toFixed(0)}k`),
        },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: sorted.map((f) =>
          f.facility_name.length > 20 ? `${f.facility_name.slice(0, 19)}...` : f.facility_name
        ),
        axisLabel: { fontSize: 10 },
      },
      series: [
        {
          name: includeBiogenic ? "Fossil + Biogenic (t CO2e)" : "Fossil Scope 1 (t CO2e)",
          type: "bar",
          data: sorted.map((f) =>
            Math.round(f.fossil_co2e_mt + (includeBiogenic ? f.biogenic_co2_mt : 0))
          ),
          itemStyle: { color: "#0F766E", borderRadius: [0, 2, 2, 0] },
        },
      ],
    };
  }, [filtered, includeBiogenic]);

  const sortedTableRows = useMemo(
    () =>
      [...filtered].sort(
        (a, b) =>
          b.fossil_co2e_mt +
          (includeBiogenic ? b.biogenic_co2_mt : 0) -
          (a.fossil_co2e_mt + (includeBiogenic ? a.biogenic_co2_mt : 0))
      ),
    [filtered, includeBiogenic]
  );

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">US Facilities (EPA GHGRP)</h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Direct Scope 1 GHG emissions reported across US paperboard, paper, glass, aluminum, and plastics plants ({epa.latest_year}).
        </p>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 items-end pb-4 border-b border-slate-200">
        <Select
          label="Sector / NAICS Group"
          value={sector}
          onValueChange={setSector}
          options={sectors.map((s) => ({ value: s, label: s }))}
        />
        <Select
          label="State"
          value={stateCode}
          onValueChange={setStateCode}
          options={states.map((s) => ({ value: s, label: s }))}
        />
        <Select
          label="Converter Parent"
          value={tickerFilter}
          onValueChange={setTickerFilter}
          options={converterTickers.map((t) => ({ value: t, label: t }))}
        />
        <div className="flex items-center justify-between gap-2 pb-1">
          <span className="text-xs font-medium text-slate-700">Include Biogenic CO2</span>
          <Switch
            aria-label="Include Biogenic CO2"
            checked={includeBiogenic}
            onCheckedChange={setIncludeBiogenic}
          />
        </div>
      </div>

      <MetricStrip
        items={[
          { label: `US Facilities (${epa.latest_year})`, value: String(metrics.count), detail: "Sites >= 25k MT CO2e threshold" },
          {
            label: "Fossil Scope 1 CO2e",
            value: formatCompactNumber(metrics.fossil, " t"),
            detail: "Stationary fossil combustion & process",
          },
          {
            label: "Biogenic CO2 (Separate)",
            value: formatCompactNumber(metrics.bio, " t"),
            detail: includeBiogenic ? "Included in charts & ranking" : "Tracked separately per GHG Protocol",
            tone: "positive",
          },
          { label: "States Covered", value: String(metrics.statesCount), detail: "US manufacturing footprint" },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>2019-2023 US Emissions by Sector</CardTitle>
            <CardDescription>
              {includeBiogenic ? "Fossil + Biogenic CO2 (biomass/black liquor)" : "Fossil Scope 1 CO2e"}
            </CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={sectorTrendOption} height={320} ariaLabel="EPA GHGRP 2019 to 2023 sector trend" />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Top 12 Emitting US Facilities ({epa.latest_year})</CardTitle>
            <CardDescription>Filtered real EPA FLIGHT reporters</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={topFacilitiesOption} height={320} ariaLabel="Top 12 emitting US packaging facilities" />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
          <div>
            <CardTitle>EPA GHGRP Facility Registry</CardTitle>
            <CardDescription>
              Showing {Math.min(limit, sortedTableRows.length)} of {sortedTableRows.length} facilities
            </CardDescription>
          </div>
          <div className="w-full sm:w-64">
            <Input
              aria-label="Search EPA facilities"
              placeholder="Filter facility, parent, city..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Facility</TableHead>
                <TableHead>Parent Company</TableHead>
                <TableHead>Ticker</TableHead>
                <TableHead>State</TableHead>
                <TableHead>Sector</TableHead>
                <TableHead className="text-right">Fossil (t)</TableHead>
                <TableHead className="text-right">Biogenic (t)</TableHead>
                <TableHead className="text-right">YoY</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {sortedTableRows.slice(0, limit).map((f) => (
                <TableRow key={f.facility_id}>
                  <TableCell className="font-medium text-slate-900 whitespace-normal max-w-[210px]">
                    {f.facility_name}
                  </TableCell>
                  <TableCell className="text-slate-600 whitespace-normal max-w-[200px]">
                    {f.parent_company || "-"}
                  </TableCell>
                  <TableCell className="font-mono-tabular text-xs font-semibold">
                    {f.converter_ticker ?? "-"}
                  </TableCell>
                  <TableCell className="font-mono-tabular">{f.state}</TableCell>
                  <TableCell className="text-xs text-slate-600 whitespace-normal max-w-[140px]">
                    {f.sector_label}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {formatCompactNumber(f.fossil_co2e_mt)}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {f.biogenic_co2_mt > 0 ? formatCompactNumber(f.biogenic_co2_mt) : "-"}
                  </TableCell>
                  <TableCell className="text-right font-mono-tabular">
                    {f.yoy_fossil_pct !== null
                      ? `${f.yoy_fossil_pct >= 0 ? "+" : ""}${f.yoy_fossil_pct.toFixed(1)}%`
                      : "-"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
          {sortedTableRows.length > limit && (
            <div className="mt-3 flex justify-center">
              <Button variant="outline" size="sm" onClick={() => setLimit((l) => l + 50)}>
                Show 50 More ({sortedTableRows.length - limit} remaining)
              </Button>
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
