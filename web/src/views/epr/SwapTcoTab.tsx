import { useMemo, useState } from "react";
import { EChart } from "@/components/charts/EChart";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { MetricStrip } from "@/components/ui/metric-strip";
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
  const [jurisdiction, setJurisdiction] = useState("california_2027");
  const [applyEcoMod, setApplyEcoMod] = useState(true);
  const [showSpecs, setShowSpecs] = useState(false);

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

  const beValue =
    swap.breakeven.status === "cheaper_at_origin"
      ? "0 mi"
      : swap.breakeven.status === "breakeven_exists" && swap.breakeven.breakeven_miles !== null
        ? `${Math.round(swap.breakeven.breakeven_miles).toLocaleString()} mi`
        : "None";

  const beSubtitle =
    swap.breakeven.status === "cheaper_at_origin"
      ? "Alternative cheaper at origin (0 mi)"
      : swap.breakeven.status === "breakeven_exists"
        ? "Haul distance crossover point"
        : "No freight radius crossover";

  const stackOption = useMemo(
    () => ({
      tooltip: { trigger: "axis", axisPointer: { type: "shadow" } },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 20, top: 56, bottom: 26 },
      xAxis: { type: "category", data: ["Incumbent", "Alternative"] },
      yAxis: { type: "value", name: "$ / 1k", nameGap: 12, nameTextStyle: { fontSize: 11 } },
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
          itemStyle: { color: "#64748B" },
        },
        {
          name: "Warehousing",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.warehouse_per_1k.toFixed(2)), Number(swap.alternative.warehouse_per_1k.toFixed(2))],
          itemStyle: { color: "#CBD5E1" },
        },
        {
          name: "Statutory EPR",
          type: "bar",
          stack: "tco",
          data: [Number(swap.incumbent.epr_per_1k.toFixed(2)), Number(swap.alternative.epr_per_1k.toFixed(2))],
          itemStyle: { color: "#D97706" },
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

    const markLines: Array<Record<string, unknown>> = [
      {
        xAxis: haulMiles,
        lineStyle: { type: "dotted", color: "#475569", width: 1.5 },
        label: { formatter: `Haul: ${haulMiles} mi`, fontSize: 10, position: "insideEndTop" },
      },
    ];
    if (beMiles !== null && beMiles > 0 && beMiles <= 1800) {
      markLines.push({
        xAxis: beMiles,
        lineStyle: { type: "dashed", color: "#0F766E", width: 1.5 },
        label: { formatter: `Break-even: ${Math.round(beMiles)} mi`, fontSize: 10, position: "insideMiddleTop" },
      });
    }

    return {
      tooltip: { trigger: "axis" },
      legend: { top: 0, left: "center", textStyle: { fontSize: 11 } },
      grid: { left: 56, right: 20, top: 48, bottom: 44 },
      xAxis: {
        type: "value",
        min: 0,
        max: 1800,
        name: "One-Way Freight Distance (miles)",
        nameLocation: "middle",
        nameGap: 28,
        nameTextStyle: { fontSize: 11 },
      },
      yAxis: { type: "value", name: "$ / 1k", nameGap: 12, nameTextStyle: { fontSize: 11 } },
      series: [
        {
          name: "Incumbent TCO",
          type: "line",
          smooth: false,
          data: curve.map((p) => [p.distance_miles, Number(p.incumbent_tco_per_1k.toFixed(2))]),
          itemStyle: { color: "#94A3B8" },
          lineStyle: { width: 2 },
          markLine: {
            symbol: "none",
            data: markLines,
          },
        },
        {
          name: "Alternative TCO",
          type: "line",
          smooth: false,
          data: curve.map((p) => [p.distance_miles, Number(p.alternative_tco_per_1k.toFixed(2))]),
          itemStyle: { color: "#0F766E" },
          lineStyle: { width: 2.5 },
        },
      ],
    };
  }, [incSpec, altSpec, eprConfig, freightRate, jurisdiction, applyEcoMod, carbonPrice, haulMiles, swap.breakeven.breakeven_miles]);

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
      tooltip: {
        position: "top",
        formatter: (p: { data: [number, number, number] }) => {
          const val = Number(p.data[2]);
          return `Savings: ${val >= 0 ? "+" : "-"}$${Math.abs(val).toLocaleString("en-US", {
            minimumFractionDigits: 2,
            maximumFractionDigits: 2,
          })} / 1k`;
        },
      },
      grid: { left: 84, right: 20, top: 16, bottom: 76 },
      xAxis: { type: "category", data: sensDistances.map((d) => `${d} mi`) },
      yAxis: {
        type: "category",
        data: bomDeltas.map((d) => `${d >= 0 ? "+" : ""}${d.toFixed(3)} $/u`),
      },
      visualMap: {
        min: -bound,
        max: bound,
        calculable: false,
        orient: "horizontal",
        left: "center",
        bottom: 4,
        itemWidth: 12,
        itemHeight: 180,
        text: ["Alt Wins ($)", "Inc Wins ($)"],
        textStyle: { fontSize: 10 },
        inRange: { color: ["#DC2626", "#F8FAFC", "#0F766E"] },
      },
      series: [
        {
          name: "Savings $/1k",
          type: "heatmap",
          data: points,
          label: {
            show: true,
            fontSize: 10,
            formatter: (p: { data: [number, number, number] }) => {
              const v = Number(p.data[2]);
              const sign = v >= 0 ? "+" : "-";
              const abs = Math.abs(v);
              return abs >= 1000
                ? `${sign}$${(abs / 1000).toFixed(1)}k`
                : `${sign}$${Math.round(abs)}`;
            },
          },
        },
      ],
    };
  }, [incSpec, altSpec, eprConfig, freightRate, jurisdiction, applyEcoMod, carbonPrice]);

  return (
    <div className="space-y-5">
      <div className="grid grid-cols-1 md:grid-cols-12 gap-3 items-end pb-4 border-b border-slate-200">
        <div className="md:col-span-4">
          <Select
            label="Packaging Swap Archetype Preset"
            value={presetKey}
            onValueChange={handlePresetChange}
            options={SWAP_PRESETS.map((p) => ({ value: p.key, label: p.label }))}
          />
        </div>
        <div className="md:col-span-3">
          <Select
            label="EPR Schedule"
            value={jurisdiction}
            onValueChange={setJurisdiction}
            options={Object.values(eprConfig.schedules).map((s) => ({
              value: s.key,
              label: s.label,
            }))}
          />
        </div>
        <div className="md:col-span-2 space-y-1">
          <div className="flex justify-between text-xs text-slate-600">
            <span>Haul Distance</span>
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
        <div className="md:col-span-3 flex items-center justify-between gap-2 pb-0.5">
          <div className="flex items-center gap-2">
            <span className="text-xs font-medium text-slate-700">Eco-Mod</span>
            <Switch
              aria-label="Toggle Eco-Modulation on Swap"
              checked={applyEcoMod}
              onCheckedChange={setApplyEcoMod}
            />
          </div>
          <Button
            variant="outline"
            size="sm"
            onClick={() => setShowSpecs((prev) => !prev)}
          >
            {showSpecs ? "Hide Specs" : "Edit Specs"}
          </Button>
        </div>
      </div>

      {showSpecs && (
        <div className="rounded-md border border-slate-200 bg-slate-50/60 grid grid-cols-1 lg:grid-cols-3 divide-y lg:divide-y-0 lg:divide-x divide-slate-200">
          <div className="p-4 space-y-2.5">
            <div className="text-xs font-semibold text-slate-900">Incumbent Format</div>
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
                min={0}
                step="any"
                value={incSpec.unit_bom_usd}
                onChange={(e) =>
                  setIncSpec((s) => ({ ...s, unit_bom_usd: Math.max(0, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Weight (kg)"
                type="number"
                min={0}
                step="any"
                value={incSpec.unit_weight_kg}
                onChange={(e) =>
                  setIncSpec((s) => ({ ...s, unit_weight_kg: Math.max(0, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Units / Pallet"
                type="number"
                min={1}
                step={1}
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
                step={1}
                value={incSpec.recycled_content_pct}
                onChange={(e) =>
                  setIncSpec((s) => ({
                    ...s,
                    recycled_content_pct: Math.min(100, Math.max(0, Number(e.target.value) || 0)),
                  }))
                }
              />
            </div>
          </div>

          <div className="p-4 space-y-2.5">
            <div className="text-xs font-semibold text-slate-900">Alternative Format</div>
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
                min={0}
                step="any"
                value={altSpec.unit_bom_usd}
                onChange={(e) =>
                  setAltSpec((s) => ({ ...s, unit_bom_usd: Math.max(0, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Weight (kg)"
                type="number"
                min={0}
                step="any"
                value={altSpec.unit_weight_kg}
                onChange={(e) =>
                  setAltSpec((s) => ({ ...s, unit_weight_kg: Math.max(0, Number(e.target.value) || 0) }))
                }
              />
              <Input
                label="Units / Pallet"
                type="number"
                min={1}
                step={1}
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
                step={1}
                value={altSpec.recycled_content_pct}
                onChange={(e) =>
                  setAltSpec((s) => ({
                    ...s,
                    recycled_content_pct: Math.min(100, Math.max(0, Number(e.target.value) || 0)),
                  }))
                }
              />
            </div>
          </div>

          <div className="p-4 space-y-2.5">
            <div className="text-xs font-semibold text-slate-900">Lane &amp; Demand</div>
            <div className="grid grid-cols-2 gap-2">
              <Input
                label="FTL Rate ($/mi)"
                type="number"
                min={0.5}
                step="any"
                value={freightRate}
                onChange={(e) => setFreightRate(Math.max(0.5, Number(e.target.value) || 3.25))}
              />
              <Input
                label="Carbon ($/t CO2e)"
                type="number"
                min={0}
                step={5}
                value={carbonPrice}
                onChange={(e) => setCarbonPrice(Math.max(0, Number(e.target.value) || 0))}
              />
            </div>
            <Input
              label="Annual Demand (units)"
              type="number"
              min={1000}
              step={1000}
              value={annualUnits}
              onChange={(e) => setAnnualUnits(Math.max(1000, Math.round(Number(e.target.value) || 1000000)))}
            />
          </div>
        </div>
      )}

      <p className="text-xs text-slate-700 leading-relaxed">
        <span className="font-semibold text-slate-900">Verdict: </span>
        {swap.net_savings_per_1k >= 0
          ? `At ${haulMiles} mi, switching saves ${formatSignedCurrency(swap.net_savings_per_1k, 2)} / 1k units (${formatSignedCurrency(swap.annual_ebitda_impact_usd)} annual EBITDA)`
          : `At ${haulMiles} mi, alternative trails by ${formatSignedCurrency(swap.net_savings_per_1k, 2)} / 1k units`}
        {` with ${(altSpec.units_per_pallet / Math.max(1, incSpec.units_per_pallet)).toFixed(1)}x pallet density; `}
        {swap.breakeven.status === "cheaper_at_origin"
          ? "alternative wins at every haul distance from 0 mi onward."
          : swap.breakeven.status === "breakeven_exists" && swap.breakeven.breakeven_miles !== null
            ? `freight density flips TCO positive past ${Math.round(swap.breakeven.breakeven_miles).toLocaleString()} mi.`
            : "no freight break-even exists on this lane."}
      </p>

      <MetricStrip
        items={[
          {
            label: "TCO Delta / 1k",
            value: formatSignedCurrency(swap.net_savings_per_1k, 2),
            detail: swap.net_savings_per_1k >= 0 ? "Alternative saves per 1k" : "Incumbent cheaper per 1k",
            tone: swap.net_savings_per_1k >= 0 ? "positive" : "negative",
          },
          {
            label: "Annual EBITDA Impact",
            value: formatSignedCurrency(swap.annual_ebitda_impact_usd),
            detail: `At ${(annualUnits / 1_000_000).toFixed(2)}M units / yr`,
            tone: swap.annual_ebitda_impact_usd >= 0 ? "positive" : "negative",
          },
          {
            label: "Break-Even Radius",
            value: beValue,
            detail: beSubtitle,
          },
          {
            label: "Annual CO2e Reduction",
            value: `${formatCompactNumber(swap.annual_co2e_reduction_kg / 1000, " t")}`,
            detail: `${swap.co2e_reduction_pct.toFixed(1)}% vs incumbent`,
            tone: swap.co2e_reduction_pct >= 0 ? "positive" : "negative",
          },
        ]}
      />

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
        <Card>
          <CardHeader>
            <CardTitle>
              {swap.net_savings_per_1k >= 0
                ? `At ${haulMiles} mi, Alternative saves ${formatSignedCurrency(swap.net_savings_per_1k, 2)} per 1k units`
                : `At ${haulMiles} mi, Incumbent holds a $${Math.abs(swap.net_savings_per_1k).toFixed(2)} / 1k lead`}
            </CardTitle>
            <CardDescription>Landed TCO cost stack ($ per 1,000 units) across BOM, freight, warehousing, EPR, and carbon</CardDescription>
          </CardHeader>
          <CardContent>
            <EChart option={stackOption} height={320} ariaLabel="Stacked TCO breakdown chart" />
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>
              {swap.breakeven.status === "cheaper_at_origin"
                ? "Pallet density advantage: Alternative wins from 0 mi onward"
                : swap.breakeven.status === "breakeven_exists" && swap.breakeven.breakeven_miles !== null
                  ? `Crossover at ${Math.round(swap.breakeven.breakeven_miles).toLocaleString()} mi: freight density erases BOM gap`
                  : "Logistics Radius Crossover"}
            </CardTitle>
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
          <CardDescription>Teal cells indicate net landed TCO savings for alternative format</CardDescription>
        </CardHeader>
        <CardContent>
          <EChart option={heatmapOption} height={330} ariaLabel="2D distance vs BOM sensitivity heatmap" />
        </CardContent>
      </Card>
    </div>
  );
}
