import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import type { ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { MetricStrip } from "@/components/ui/metric-strip";
import { Select } from "@/components/ui/select";
import { StoryNext } from "@/components/ui/story-next";
import { Switch } from "@/components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { formatCompactNumber } from "@/lib/format";
import type { EpaDataset, EpaGhgrpWasteDataset, EpaWarmV16Dataset } from "@/lib/realTypes";

interface FacilitiesViewProps {
  epa: EpaDataset;
  ghgrpWaste?: EpaGhgrpWasteDataset;
  warmV16?: EpaWarmV16Dataset;
  onNavigate?: (view: ViewId) => void;
}

const SECTOR_COLORS = ["#0F766E", "#0F172A", "#64748B", "#D97706", "#DC2626", "#94A3B8"];

export function FacilitiesView({ epa, ghgrpWaste, warmV16, onNavigate }: FacilitiesViewProps) {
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

  const sectorTrendHeadline = useMemo(() => {
    if (includeBiogenic) {
      return `Including ${formatCompactNumber(metrics.bio, " t")} of wood-waste BIOCO2 flips paperboard mills to #1`;
    }
    const years = Array.from(new Set(epa.yearly_by_sector.map((r) => r.year))).sort();
    const firstYr = years[0];
    const lastYr = years[years.length - 1];
    const relevant = epa.yearly_by_sector.filter((r) => sector === "All" || r.sector_label === sector);
    const vFirst = relevant.filter((r) => r.year === firstYr).reduce((a, r) => a + r.fossil_co2e_mt, 0);
    const vLast = relevant.filter((r) => r.year === lastYr).reduce((a, r) => a + r.fossil_co2e_mt, 0);
    if (vFirst > 0) {
      const pct = ((vLast - vFirst) / vFirst) * 100;
      const dir = pct >= 0 ? `rose +${pct.toFixed(1)}%` : `fell ${Math.abs(pct).toFixed(1)}%`;
      const subject = sector === "All" ? "US packaging-chain fossil CO2e" : `${sector} fossil CO2e`;
      return `${subject} ${dir} (${firstYr}-${lastYr})`;
    }
    return `2019-2023 US Emissions by Sector`;
  }, [epa.yearly_by_sector, sector, includeBiogenic, metrics.bio]);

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

  const topFacilitiesHeadline = useMemo(() => {
    const sorted = [...filtered].sort(
      (a, b) =>
        b.fossil_co2e_mt +
        (includeBiogenic ? b.biogenic_co2_mt : 0) -
        (a.fossil_co2e_mt + (includeBiogenic ? a.biogenic_co2_mt : 0))
    );
    const total = sorted.reduce(
      (a, f) => a + f.fossil_co2e_mt + (includeBiogenic ? f.biogenic_co2_mt : 0),
      0
    );
    const top12 = sorted
      .slice(0, 12)
      .reduce((a, f) => a + f.fossil_co2e_mt + (includeBiogenic ? f.biogenic_co2_mt : 0), 0);
    const byState = new Map<string, number>();
    for (const f of sorted) {
      byState.set(
        f.state,
        (byState.get(f.state) ?? 0) + f.fossil_co2e_mt + (includeBiogenic ? f.biogenic_co2_mt : 0)
      );
    }
    const topState = Array.from(byState.entries()).sort((a, b) => b[1] - a[1])[0]?.[0];
    const sharePct = total > 0 ? (top12 / total) * 100 : 0;
    if (sorted.length <= 12) {
      return `Top ${sorted.length} sites in current slice (${epa.latest_year})`;
    }
    return `Top 12 sites emit ${sharePct.toFixed(1)}% of filtered total; ${topState ?? "US"} leads states`;
  }, [filtered, includeBiogenic, epa.latest_year]);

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

  const mswLandfillTrend = useMemo(() => {
    const rows = (ghgrpWaste?.yearly_by_subsector ?? []).filter((r) => r.subsector_id === 22);
    return [...rows].sort((a, b) => a.year - b.year);
  }, [ghgrpWaste]);

  const msw2023 = mswLandfillTrend[mswLandfillTrend.length - 1];

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">
          US Plants &amp; Landfills
        </h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Upstream resin plants emit 39x more fossil CO2e than plastics converters, while 1,333 US municipal landfills emit 82.4M t (98% methane CH4).
        </p>
      </div>

      <Tabs defaultValue="plants">
        <TabsList>
          <TabsTrigger value="plants">
            Packaging Plants ({epa.facility_count})
          </TabsTrigger>
          {(ghgrpWaste || warmV16) && (
            <TabsTrigger value="landfills">
              US Landfills &amp; Lifecycle Carbon (WARM v16)
            </TabsTrigger>
          )}
        </TabsList>

        <TabsContent value="plants" className="space-y-5">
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
                <CardTitle>{sectorTrendHeadline}</CardTitle>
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
                <CardTitle>{topFacilitiesHeadline}</CardTitle>
                <CardDescription>Filtered real EPA FLIGHT reporters ({epa.latest_year})</CardDescription>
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
        </TabsContent>

        {(ghgrpWaste || warmV16) && (
          <TabsContent value="landfills" className="space-y-5">
            {msw2023 && (
              <MetricStrip
                items={[
                  { label: "US Municipal Landfills (2023)", value: String(msw2023.facility_count), detail: "EPA GHGRP Subpart HH reporters" },
                  { label: "Methane Emissions (CO2e)", value: formatCompactNumber(msw2023.methane_ch4_co2e_mt, " t"), detail: "3.24M MT physical CH4 (AR4 GWP 25)", tone: "amber" },
                  { label: "2019-2023 Trend", value: "-7.8%", detail: "89.4M -> 82.4M t non-biogenic CO2e", tone: "positive" },
                  { label: "Aluminum Recycling Factor", value: "-9.13 t", detail: "WARM v16 MTCO2e/short ton vs -0.93 Mixed Plastics" },
                ]}
              />
            )}

            {warmV16 && (
              <Card>
                <CardHeader>
                  <CardTitle>EPA WARM v16 Lifecycle Emission Factors (MTCO2e per short ton)</CardTitle>
                  <CardDescription>
                    Negative numbers represent net greenhouse gas emissions avoided vs baseline; NA indicates non-viable recycling pathway in EPA WARM v16
                  </CardDescription>
                </CardHeader>
                <CardContent>
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>Packaging Material</TableHead>
                        <TableHead>Group</TableHead>
                        <TableHead className="text-right">Source Reduction</TableHead>
                        <TableHead className="text-right">Recycling</TableHead>
                        <TableHead className="text-right">Landfilling</TableHead>
                        <TableHead className="text-right">Combustion</TableHead>
                        <TableHead className="text-right">Recycle vs Landfill</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {warmV16.materials.map((m) => (
                        <TableRow key={m.material}>
                          <TableCell className="font-medium text-slate-900">{m.material}</TableCell>
                          <TableCell className="text-xs text-slate-600 capitalize">{m.category}</TableCell>
                          <TableCell className="text-right font-mono-tabular">
                            {m.ghg_mtco2e_per_short_ton.source_reduction !== null
                              ? m.ghg_mtco2e_per_short_ton.source_reduction.toFixed(2)
                              : "NA"}
                          </TableCell>
                          <TableCell className="text-right font-mono-tabular font-semibold text-teal-700">
                            {m.ghg_mtco2e_per_short_ton.recycling !== null
                              ? m.ghg_mtco2e_per_short_ton.recycling.toFixed(2)
                              : "NA"}
                          </TableCell>
                          <TableCell className="text-right font-mono-tabular">
                            {m.ghg_mtco2e_per_short_ton.landfilling !== null
                              ? m.ghg_mtco2e_per_short_ton.landfilling.toFixed(2)
                              : "NA"}
                          </TableCell>
                          <TableCell className="text-right font-mono-tabular">
                            {m.ghg_mtco2e_per_short_ton.combustion !== null
                              ? m.ghg_mtco2e_per_short_ton.combustion.toFixed(2)
                              : "NA"}
                          </TableCell>
                          <TableCell className="text-right font-mono-tabular font-semibold">
                            {m.recycle_minus_landfill_mtco2e !== null
                              ? m.recycle_minus_landfill_mtco2e.toFixed(2)
                              : "NA"}
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </CardContent>
              </Card>
            )}

            {ghgrpWaste && (
              <Card>
                <CardHeader>
                  <CardTitle>Top 20 Emitting US Municipal Landfills (2023 EPA GHGRP)</CardTitle>
                  <CardDescription>Ranked by non-biogenic CO2e (predominantly CH4 methane)</CardDescription>
                </CardHeader>
                <CardContent>
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>Landfill</TableHead>
                        <TableHead>Operator / Authority</TableHead>
                        <TableHead>City</TableHead>
                        <TableHead>State</TableHead>
                        <TableHead className="text-right">Methane CH4 (t CO2e)</TableHead>
                        <TableHead className="text-right">Total Non-Bio (t)</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {ghgrpWaste.top_municipal_landfills_2023.map((lf) => (
                        <TableRow key={lf.facility_id}>
                          <TableCell className="font-medium text-slate-900 whitespace-normal max-w-[220px]">
                            {lf.facility_name}
                          </TableCell>
                          <TableCell className="text-slate-600 whitespace-normal max-w-[200px]">
                            {lf.parent_company || "-"}
                          </TableCell>
                          <TableCell className="text-slate-600">{lf.city}</TableCell>
                          <TableCell className="font-mono-tabular">{lf.state}</TableCell>
                          <TableCell className="text-right font-mono-tabular font-semibold text-amber-700">
                            {formatCompactNumber(lf.methane_ch4_co2e_mt)}
                          </TableCell>
                          <TableCell className="text-right font-mono-tabular">
                            {formatCompactNumber(lf.non_biogenic_total_mt)}
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </CardContent>
              </Card>
            )}
          </TabsContent>
        )}
      </Tabs>

      {onNavigate && (
        <StoryNext
          prompt="Next: When does switching packaging formats actually pay for itself?"
          targetLabel="TCO & Custom BOM"
          targetView="tco-bom"
          onNavigate={onNavigate}
        />
      )}
    </div>
  );
}
