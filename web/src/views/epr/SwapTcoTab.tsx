import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { KpiCard } from "@/components/ui/kpi-card";
import { Select } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { Switch } from "@/components/ui/switch";
import {
  build2dTcoSensitivityGrid,
  buildDistanceSensitivityCurve,
  comparePackagingSwap,
} from "@/lib/eprEconomics";
import { formatCompactNumber, formatSignedCurrency } from "@/lib/format";
import type { EprConfig, PackagingFormatSpec } from "@/lib/types";

interface SwapTcoTabProps {
  eprConfig: EprConfig;
}

const SWAP_PRESETS = [
  {
    key: "foam_to_fiber",
    label: "EPS Foam Shipper -> Nestable Molded Fiber",
    incKey: "rigid_foam_shipper",
    altKey: "nestable_fiber_shipper",
  },
  {
    key: "pp_to_paperboard",
    label: "Virgin PP Container -> High-PCR Paperboard Tub",
    incKey: "virgin_pp_container",
    altKey: "pcr_paperboard_container",
  },
  {
    key: "glass_to_can",
    label: "Flint Glass Bottle -> Beverage Aluminum Can",
    incKey: "glass_bottle_standard",
    altKey: "aluminum_can_standard",
  },
];

export function SwapTcoTab({ eprConfig }: SwapTcoTabProps) {
  const [presetKey, setPresetKey] = useState(SWAP_PRESETS[0].key);
  const [jurisdiction, setJurisdiction] = useState("oregon_2026");
  const [applyEcoMod, setApplyEcoMod] = useState(true);

  const initialPreset = SWAP_PRESETS[0];
  const [incSpec, setIncSpec] = useState<PackagingFormatSpec>(
    () => eprConfig.archetypes[initialPreset.incKey]
  );
  const [altSpec, setAltSpec] = useState<PackagingFormatSpec>(
    () => eprConfig.archetypes[initialPreset.altKey]
  );

  const [haulMiles, setHaulMiles] = useState(600);
  const [freightRate, setFreightRate] = useState(3.25);
  const [annualUnits, setAnnualUnits] = useState(1_000_000);
  const [carbonPrice, setCarbonPrice] = useState(0);

  const handlePresetChange = (nextKey: string) => {
    setPresetKey(nextKey);
    const p = SWAP_PRESETS.find((x) => x.key === nextKey) ?? SWAP_PRESETS[0];
    setIncSpec(eprConfig.archetypes[p.incKey]);
    setAltSpec(eprConfig.archetypes[p.altKey]);
  };

  const materialCategories = Object.keys(eprConfig.schedules[jurisdiction].base_rates_per_lb);

  const swap = useMemo(
    () =>
      comparePackagingSwap(
        incSpec,
        altSpec,
        eprConfig,
        haulMiles,
        freightRate,
        annualUnits,
        jurisdiction,
        applyEcoMod,
        carbonPrice
      ),
    [incSpec, altSpec, eprConfig, haulMiles, freightRate, annualUnits, jurisdiction, applyEcoMod, carbonPrice]
  );

  const beText =
    swap.breakeven.status === "cheaper_at_origin"
      ? "0 mi (wins at origin)"
      : swap.breakeven.status === "breakeven_exists" && swap.breakeven.breakeven_miles !== null
        ? `${Math.round(swap.breakeven.breakeven_miles).toLocaleString()} mi`
        : "No freight crossover";

  const stackOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 16, top: 38, bottom: 28 },
      xAxis: { type: "category", data: ["Incumbent", "Alternative"] },
      yAxis: { type: "value", name: "$ / 1k units" },
      series: [
        {
          name: "BOM",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.bom_per_1k.toFixed(2)), Number(swap.alternative.bom_per_1k.toFixed(2))],
          itemStyle: { color: "#334155" },
        },
        {
          name: "Freight",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.freight_per_1k.toFixed(2)), Number(swap.alternative.freight_per_1k.toFixed(2))],
          itemStyle: { color: "#1D4ED8" },
        },
        {
          name: "Warehousing",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.warehouse_per_1k.toFixed(2)), Number(swap.alternative.warehouse_per_1k.toFixed(2))],
          itemStyle: { color: "#64748B" },
        },
        {
          name: "Statutory EPR",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.epr_per_1k.toFixed(2)), Number(swap.alternative.epr_per_1k.toFixed(2))],
          itemStyle: { color: "#B45309" },
        },
        {
          name: "Carbon",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.carbon_per_1k.toFixed(2)), Number(swap.alternative.carbon_per_1k.toFixed(2))],
          itemStyle: { color: "#0F766E" },
        },
      ],
    }),
    [swap]
  );

  const curveOption = useMemo(() => {
    const distances = Array.from({ length: 19 }, (_, idx) => idx * 100);
    const curve = buildDistanceSensitivityCurve(
      incSpec,
      altSpec,
      eprConfig,
      distances,
      freightRate,
      jurisdiction,
      applyEcoMod,
      carbonPrice
    );
    const beMiles = swap.breakeven.breakeven_miles;

    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, textStyle: { fontSize: 11 } },
      grid: { left: 58, right: 20, top: 38, bottom: 32 },
      xAxis: {
        type: "category",
        data: curve.map((p) => `${p.distance_miles}`),
        name: "Miles",
      },
      yAxis: { type: "value", name: "$ / 1k units" },
      series: [
        {
          name: "Incumbent TCO",
          type: "line",
          smooth: false,
          data: curve.map((p) => Number(p.incumbent_tco_per_1k.toFixed(2))),
          itemStyle: { color: "#B91C1C" },
          lineStyle: { width: 2.5 },
          ...(beMiles !== null && beMiles > 0 && beMiles <= 1800
            ? {
                markLine: {
                  symbol: "none",
                  lineStyle: { type: "dashed", color: "#0F172A" },
                  data: [
                    {
                      xAxis: String(Math.round(beMiles / 100) * 100),
                      label: { formatter: `Break-even ~${Math.round(beMiles)} mi`, fontSize: 10 },
                    },
                  ],
                },
              }
            : {}),
        },
        {
          name: "Alternative TCO",
          type: "line",
          smooth: false,
          data: curve.map((p) => Number(p.alternative_tco_per_1k.toFixed(2))),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [incSpec, altSpec, eprConfig, freightRate, jurisdiction, applyEcoMod, carbonPrice, swap.breakeven.breakeven_miles]);

  const heatmapOption = useMemo(() => {
    const sensDistances = [100, 300, 600, 900, 1200, 1500];
    const baseBom = Math.max(0.05, altSpec.unit_bom_usd);
    const bomDeltas = [-0.2, -0.1, 0, 0.1, 0.2].map((pct) => Number((baseBom * pct).toFixed(4)));
    const grid = build2dTcoSensitivityGrid(
      incSpec,
      altSpec,
      eprConfig,
      sensDistances,
      bomDeltas,
      freightRate,
      jurisdiction,
      applyEcoMod,
      carbonPrice
    );

    const points: [number, number, number][] = [];
    let minVal = Infinity;
    let maxVal = -Infinity;
    grid.forEach((row, yIdx) => {
      row.values.forEach((val, xIdx) => {
        points.push([xIdx, yIdx, val]);
        if (val < minVal) minVal = val;
        if (val > maxVal) maxVal = val;
      });
    });
    const bound = Math.max(Math.abs(minVal), Math.abs(maxVal), 1);

    return {
      tooltip: { position: "top" },
      grid: { left: 82, right: 64, top: 20, bottom: 36 },
      xAxis: { type: "category", data: sensDistances.map((d) => `${d} mi`) },
      yAxis: {
        type: "category",
        data: bomDeltas.map((d) => `${d >= 0 ? "+" : ""}${d.toFixed(3)} $/u`),
      },
      visualMap: {
        min: -bound,
        max: bound,
        calculable: true,
        orient: "vertical",
        right: 4,
        top: "center",
        inRange: { color: ["#B91C1C", "#F8FAFC", "#0F766E"] },
      },
      series: [
        {
          name: "Savings $/1k",
          type: "heatmap",
          data: points,
          label: { show: true, fontSize: 10 },
        },
      ],
    };
  }, [incSpec, altSpec, eprConfig, freightRate, jurisdiction, applyEcoMod, carbonPrice]);

  return (
    <div className="space-y-4">
      <Card>
        <CardContent className="pt-5 grid grid-cols-1 md:grid-cols-3 gap-4 items-end">
          <Select
            label="Packaging Swap Archetype Preset"
            value={presetKey}
            onValueChange={handlePresetChange}
            options={SWAP_PRESETS.map((p) => ({ value: p.key, label: p.label }))}
          />
          <Select
            label="EPR Schedule"
            value={jurisdiction}
            onValueChange={setJurisdiction}
            options={Object.values(eprConfig.schedules).map((s) => ({
              value: s.key,
              label: s.label,
            }))}
          />
          <div className="flex items-center justify-between rounded-md border border-slate-200 px-3 py-2">
            <span className="text-xs font-medium text-slate-800">Eco-Modulation</span>
            <Switch
              aria-label="Toggle Eco-Modulation on Swap"
              checked={applyEcoMod}
              onCheckedChange={setApplyEcoMod}
            />
          </div>
        </CardContent>
      </Card>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        <Card>
          <CardHeader>
            <CardTitle>Incumbent Format</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2.5">
            <Select
              label="Material Category"
              value={incSpec.material_category}
              onValueChange={(v) => setIncSpec((s) => ({ ...s, material_category: v }))}
              options={materialCategories.map((c) => ({ value: c, label: c }))}
            />
            <div className="grid grid-cols-2 gap-2">
              <Input
                label="BOM ($/unit)"
                type="number"
                min={0.01}
                step={0.05}
                value={incSpec.unit_bom_usd}
                onChange={(e) =>
                  setIncSpec((s) => ({ ...s, unit_bom_usd: Math.max(0.01, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Weight (kg)"
                type="number"
                min={0.001}
                step={0.01}
                value={incSpec.unit_weight_kg}
                onChange={(e) =>
                  setIncSpec((s) => ({ ...s, unit_weight_kg: Math.max(0.001, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Units / Pallet"
                type="number"
                min={1}
                step={12}
                value={incSpec.units_per_pallet}
                onChange={(e) =>
                  setIncSpec((s) => ({ ...s, units_per_pallet: Math.max(1, Math.round(Number(e.target.value) || 1)) }))
                }
              />
              <Input
                label="PCR (%)"
                type="number"
                min={0}
                max={100}
                value={incSpec.recycled_content_pct}
                onChange={(e) =>
                  setIncSpec((s) => ({
                    ...s,
                    recycled_content_pct: Math.min(100, Math.max(0, Number(e.target.value) || 0)),
                  }))
                }
              />
            </div>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Alternative Format</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2.5">
            <Select
              label="Material Category"
              value={altSpec.material_category}
              onValueChange={(v) => setAltSpec((s) => ({ ...s, material_category: v }))}
              options={materialCategories.map((c) => ({ value: c, label: c }))}
            />
            <div className="grid grid-cols-2 gap-2">
              <Input
                label="BOM ($/unit)"
                type="number"
                min={0.01}
                step={0.05}
                value={altSpec.unit_bom_usd}
                onChange={(e) =>
                  setAltSpec((s) => ({ ...s, unit_bom_usd: Math.max(0.01, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Weight (kg)"
                type="number"
                min={0.001}
                step={0.01}
                value={altSpec.unit_weight_kg}
                onChange={(e) =>
                  setAltSpec((s) => ({ ...s, unit_weight_kg: Math.max(0.001, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Units / Pallet"
                type="number"
                min={1}
                step={12}
                value={altSpec.units_per_pallet}
                onChange={(e) =>
                  setAltSpec((s) => ({ ...s, units_per_pallet: Math.max(1, Math.round(Number(e.target.value) || 1)) }))
                }
              />
              <Input
                label="PCR (%)"
                type="number"
                min={0}
                max={100}
                value={altSpec.recycled_content_pct}
                onChange={(e) =>
                  setAltSpec((s) => ({
                    ...s,
                    recycled_content_pct: Math.min(100, Math.max(0, Number(e.target.value) || 0)),
                  }))
                }
              />
            </div>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Lane & Demand</CardTitle>
          </CardHeader>
          <CardContent className="space-y-3">
            <div>
              <div className="flex justify-between text-xs text-slate-600">
                <span>One-Way Haul Distance</span>
                <span className="font-mono-tabular text-slate-900">{haulMiles} mi</span>
              </div>
              <Slider
                aria-label="Haul Distance Miles"
                min={50}
                max={2000}
                step={50}
                value={[haulMiles]}
                onValueChange={([v]) => setHaulMiles(v)}
              />
            </div>
            <div className="grid grid-cols-2 gap-2">
              <Input
                label="FTL Rate ($/mi)"
                type="number"
                min={0.5}
                step={0.1}
                value={freightRate}
                onChange={(e) => setFreightRate(Math.max(0.5, Number(e.target.value) || 3.25))}
              />
              <Input
                label="Carbon ($/t CO2e)"
                type="number"
                min={0}
                step={10}
                value={carbonPrice}
                onChange={(e) => setCarbonPrice(Math.max(0, Number(e.target.value) || 0))}
              />
            </div>
            <Input
              label="Annual Demand (units)"
              type="number"
              min={10000}
              step={100000}
              value={annualUnits}
              onChange={(e) => setAnnualUnits(Math.max(1000, Math.round(Number(e.target.value) || 1000000)))}
            />
          </CardContent>
        </Card>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        <KpiCard
          label="Landed TCO Delta / 1k Units"
          value={formatSignedCurrency(swap.net_savings_per_1k, 2)}
          delta={swap.net_savings_per_1k >= 0 ? "Alternative cheaper per 1k" : "Incumbent cheaper per 1k"}
          tone={swap.net_savings_per_1k >= 0 ? "positive" : "negative"}
        />
        <KpiCard
          label="Annual EBITDA Impact"
          value={formatSignedCurrency(swap.annual_ebitda_impact_usd)}
          tone={swap.annual_ebitda_impact_usd >= 0 ? "positive" : "negative"}
        />
        <KpiCard label="Break-Even Freight Radius" value={beText} />
        <KpiCard
          label="Annual CO2e Reduction"
          value={`${formatCompactNumber(swap.annual_co2e_reduction_kg / 1000, " t")}`}
          delta={`${swap.co2e_reduction_pct.toFixed(1)}% vs incumbent`}
          tone={swap.co2e_reduction_pct >= 0 ? "positive" : "negative"}
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <CardHeader>
            <CardTitle>Landed TCO Cost Stack ($ per 1,000 Units)</CardTitle>
            <CardDescription>Evaluated at {haulMiles} miles</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={stackOption} height={320} ariaLabel="Stacked TCO breakdown chart" />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Logistics Radius Crossover</CardTitle>
            <CardDescription>Slope reflects pallet density advantage per mile</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={curveOption} height={320} ariaLabel="Logistics radius crossover line chart" />
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>2D Sensitivity: Savings ($/1k) across Haul Distance x Alternative BOM Delta</CardTitle>
          <CardDescription>Green cells indicate net landed TCO advantage for alternative</CardDescription>
        </CardHeader>
        <CardContent>
          <EChart option={heatmapOption} height={310} ariaLabel="2D distance vs BOM sensitivity heatmap" />
        </CardContent>
      </Card>
    </div>
  );
}
