import type {
  BreakevenResult,
  CustomBomRow,
  EprConfig,
  EprJurisdictionSchedule,
  EsgRow,
  FinanceRow,
  FormatTcoBreakdown,
  MigrationSimulationResult,
  PackagingFormatSpec,
  PortfolioExposureRow,
  SwapComparisonResult,
} from "./types";

export const KG_TO_LB = 2.20462262185;

export const PLASTIC_EPR_CATEGORIES = new Set<string>([
  "Plastic Containers",
  "Clear PET (#1) Rigid",
  "Flexible PE Film",
  "EPS Foam / Non-Recyclable Laminate",
  "Biodegradable Packaging",
  "Polycoated Paperboard (Plastic-Lined)",
]);

function resolveEffectiveRate(
  baseRate: number,
  category: string,
  pcrPct: number,
  rrPct: number,
  schedule: EprJurisdictionSchedule,
  applyEcoModulation: boolean,
  customOverride = false
): { factor: number; effectiveRate: number } {
  if (
    !applyEcoModulation ||
    baseRate <= 0 ||
    (schedule.pcr_bonus_max === 0 && schedule.low_recyclability_malus === 0)
  ) {
    return { factor: 1.0, effectiveRate: baseRate };
  }
  const rawFactor = computeEcoModulationFactor(
    pcrPct,
    rrPct,
    schedule.pcr_bonus_max,
    schedule.low_recyclability_malus
  );
  const fixedSurcharge = schedule.fixed_plastic_surcharge_per_lb ?? 0;
  if (!customOverride && fixedSurcharge > 0 && PLASTIC_EPR_CATEGORIES.has(category)) {
    const nonMod = Math.min(baseRate, fixedSurcharge);
    const eff = nonMod + Math.max(0, baseRate - nonMod) * rawFactor;
    return { factor: eff / baseRate, effectiveRate: eff };
  }
  return { factor: rawFactor, effectiveRate: baseRate * rawFactor };
}

function clamp(val: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, val));
}

function roundTo(val: number, decimals: number): number {
  const factor = 10 ** decimals;
  return Math.round(val * factor) / factor;
}

export function getSchedule(config: EprConfig, jurisdiction: string): EprJurisdictionSchedule {
  const schedule = config.schedules[jurisdiction];
  if (!schedule) {
    throw new Error(`Unknown jurisdiction '${jurisdiction}'`);
  }
  return schedule;
}

export function computeEcoModulationFactor(
  recycledContentPct: number,
  recyclingRatePct: number,
  pcrBonusMax = 0.15,
  lowRecyclabilityMalus = 0.10
): number {
  const pcr = clamp(recycledContentPct, 0, 100);
  const rr = clamp(recyclingRatePct, 0, 100);
  const pcrProgress = clamp((pcr - 30) / 50, 0, 1);
  const bonus = pcrBonusMax * pcrProgress;
  const malus = rr < 50 ? lowRecyclabilityMalus : 0;
  return clamp(1.0 - bonus + malus, 0.75, 1.25);
}

export function calculatePortfolioEprExposure(
  financeRows: FinanceRow[],
  esgRows: EsgRow[],
  config: EprConfig,
  jurisdiction: string,
  applyEcoModulation = true,
  customRatesPerLb?: Record<string, number>,
  coveredShare = 1.0
): PortfolioExposureRow[] {
  if (financeRows.length === 0) return [];

  const schedule = getSchedule(config, jurisdiction);
  const effectiveRates: Record<string, number> = { ...schedule.base_rates_per_lb };
  if (customRatesPerLb) {
    for (const [k, v] of Object.entries(customRatesPerLb)) {
      effectiveRates[k] = v;
    }
  }
  const customKeys = new Set(customRatesPerLb ? Object.keys(customRatesPerLb) : []);
  const rateValues = Object.values(effectiveRates);
  const fallbackRate =
    rateValues.length > 0 ? rateValues.reduce((a, b) => a + b, 0) / rateValues.length : 0.25;

  const finAgg = new Map<
    string,
    { weight: number; revenue: number; profit: number }
  >();
  for (const r of financeRows) {
    const cur = finAgg.get(r.product_line) ?? { weight: 0, revenue: 0, profit: 0 };
    cur.weight += r.total_weight_kg;
    cur.revenue += r.total_revenue;
    cur.profit += r.total_profit_margin;
    finAgg.set(r.product_line, cur);
  }

  const esgAgg = new Map<
    string,
    { pcrSum: number; rrSum: number; count: number; emissionsSum: number }
  >();
  for (const r of esgRows) {
    const cur = esgAgg.get(r.product_line) ?? {
      pcrSum: 0,
      rrSum: 0,
      count: 0,
      emissionsSum: 0,
    };
    cur.pcrSum += r.avg_recycled_material_pct;
    cur.rrSum += r.avg_recycling_rate_pct;
    cur.count += 1;
    cur.emissionsSum += r.total_emissions_kg_co2;
    esgAgg.set(r.product_line, cur);
  }

  const rows: PortfolioExposureRow[] = [];
  for (const [productLine, fin] of finAgg.entries()) {
    const esg = esgAgg.get(productLine);
    const avgPcr = esg && esg.count > 0 ? esg.pcrSum / esg.count : 0;
    const avgRr = esg && esg.count > 0 ? esg.rrSum / esg.count : 75;
    const totalEmissions = esg ? esg.emissionsSum : 0;

    const totalWeightLb = fin.weight * KG_TO_LB;
    const coveredWeightLb = totalWeightLb * coveredShare;
    const baseRate = effectiveRates[productLine] ?? fallbackRate;
    const { factor: ecoFactor, effectiveRate } = resolveEffectiveRate(
      baseRate,
      productLine,
      avgPcr,
      avgRr,
      schedule,
      applyEcoModulation,
      customKeys.has(productLine)
    );
    const grossFee = coveredWeightLb * baseRate;
    const netFee = coveredWeightLb * effectiveRate;
    const ecoSavings = grossFee - netFee;
    const postProfit = fin.profit - netFee;
    const preMargin = fin.revenue > 0 ? (fin.profit / fin.revenue) * 100 : 0;
    const postMargin = fin.revenue > 0 ? (postProfit / fin.revenue) * 100 : 0;
    const eprPctRev = fin.revenue > 0 ? (netFee / fin.revenue) * 100 : 0;
    const compressionBps = (preMargin - postMargin) * 100;

    rows.push({
      product_line: productLine,
      total_weight_kg: fin.weight,
      total_revenue: fin.revenue,
      total_profit_margin: fin.profit,
      avg_recycled_material_pct: avgPcr,
      avg_recycling_rate_pct: avgRr,
      total_emissions_kg_co2: totalEmissions,
      total_weight_lb: totalWeightLb,
      covered_weight_lb: coveredWeightLb,
      base_rate_per_lb: baseRate,
      eco_mod_factor: ecoFactor,
      effective_rate_per_lb: effectiveRate,
      gross_epr_fee_usd: grossFee,
      net_epr_fee_usd: netFee,
      eco_mod_savings_usd: ecoSavings,
      post_epr_profit_usd: postProfit,
      pre_epr_margin_pct: preMargin,
      post_epr_margin_pct: postMargin,
      epr_pct_of_revenue: eprPctRev,
      margin_compression_bps: compressionBps,
    });
  }

  return rows.sort((a, b) => b.net_epr_fee_usd - a.net_epr_fee_usd);
}

export function evaluateFormatTco(
  spec: PackagingFormatSpec,
  config: EprConfig,
  freightDistanceMiles: number,
  freightRatePerMileUsd = 3.25,
  jurisdiction = "california_2027",
  applyEcoModulation = true,
  customRatePerLb?: number,
  carbonPricePerTonneUsd = 0
): FormatTcoBreakdown {
  const schedule = getSchedule(config, jurisdiction);
  const customOverride = customRatePerLb !== undefined;
  const baseRate =
    customRatePerLb !== undefined
      ? customRatePerLb
      : schedule.base_rates_per_lb[spec.material_category] ?? 0.25;
  const { effectiveRate } = resolveEffectiveRate(
    baseRate,
    spec.material_category,
    spec.recycled_content_pct,
    spec.recycling_rate_pct,
    schedule,
    applyEcoModulation,
    customOverride
  );

  const unitsPerTruck = spec.units_per_pallet * spec.pallets_per_truckload;
  const bomPer1k = spec.unit_bom_usd * 1000;
  const freightPer1k =
    ((freightDistanceMiles * freightRatePerMileUsd) / unitsPerTruck) * 1000;
  const warehousePer1k =
    ((spec.storage_months * spec.monthly_pallet_storage_usd) / spec.units_per_pallet) *
    1000;
  const compFee = schedule.component_fee_usd_per_unit ?? 0;
  const compPer1k =
    !customOverride && PLASTIC_EPR_CATEGORIES.has(spec.material_category)
      ? compFee * 1000
      : 0;
  const eprPer1k = spec.unit_weight_kg * KG_TO_LB * effectiveRate * 1000 + compPer1k;
  const co2eKgPer1k = spec.co2e_kg_per_unit * 1000;
  const carbonPer1k = (co2eKgPer1k / 1000) * carbonPricePerTonneUsd;
  const landedTcoPer1k =
    bomPer1k + freightPer1k + warehousePer1k + eprPer1k + carbonPer1k;

  return {
    bom_per_1k: bomPer1k,
    freight_per_1k: freightPer1k,
    warehouse_per_1k: warehousePer1k,
    epr_per_1k: eprPer1k,
    carbon_per_1k: carbonPer1k,
    landed_tco_per_1k: landedTcoPer1k,
    units_per_truck: unitsPerTruck,
    effective_epr_rate_per_lb: effectiveRate,
    co2e_kg_per_1k: co2eKgPer1k,
  };
}

export function computeBreakevenFreightRadius(
  incumbent: PackagingFormatSpec,
  alternative: PackagingFormatSpec,
  config: EprConfig,
  freightRatePerMileUsd = 3.25,
  jurisdiction = "california_2027",
  applyEcoModulation = true,
  carbonPricePerTonneUsd = 0
): BreakevenResult {
  const inc0 = evaluateFormatTco(
    incumbent,
    config,
    0,
    freightRatePerMileUsd,
    jurisdiction,
    applyEcoModulation,
    undefined,
    carbonPricePerTonneUsd
  );
  const alt0 = evaluateFormatTco(
    alternative,
    config,
    0,
    freightRatePerMileUsd,
    jurisdiction,
    applyEcoModulation,
    undefined,
    carbonPricePerTonneUsd
  );

  const nonFreightDelta = alt0.landed_tco_per_1k - inc0.landed_tco_per_1k;
  const incSlope = (freightRatePerMileUsd / inc0.units_per_truck) * 1000;
  const altSlope = (freightRatePerMileUsd / alt0.units_per_truck) * 1000;
  const freightSavingsPerMile = incSlope - altSlope;

  const tol = 1e-9;
  if (Math.abs(freightSavingsPerMile) <= tol) {
    const status =
      Math.abs(nonFreightDelta) <= 1e-6
        ? "equivalent"
        : nonFreightDelta < 0
          ? "cheaper_at_origin"
          : "no_freight_breakeven";
    return {
      breakeven_miles: null,
      status,
      non_freight_delta_per_1k: nonFreightDelta,
      freight_savings_per_mile_per_1k: freightSavingsPerMile,
    };
  }

  if (nonFreightDelta <= 0 && freightSavingsPerMile > 0) {
    return {
      breakeven_miles: 0,
      status: "cheaper_at_origin",
      non_freight_delta_per_1k: nonFreightDelta,
      freight_savings_per_mile_per_1k: freightSavingsPerMile,
    };
  }

  if (
    (nonFreightDelta > 0 && freightSavingsPerMile > 0) ||
    (nonFreightDelta < 0 && freightSavingsPerMile < 0)
  ) {
    return {
      breakeven_miles: nonFreightDelta / freightSavingsPerMile,
      status: "breakeven_exists",
      non_freight_delta_per_1k: nonFreightDelta,
      freight_savings_per_mile_per_1k: freightSavingsPerMile,
    };
  }

  return {
    breakeven_miles: null,
    status: "no_freight_breakeven",
    non_freight_delta_per_1k: nonFreightDelta,
    freight_savings_per_mile_per_1k: freightSavingsPerMile,
  };
}

export function comparePackagingSwap(
  incumbent: PackagingFormatSpec,
  alternative: PackagingFormatSpec,
  config: EprConfig,
  freightDistanceMiles = 500,
  freightRatePerMileUsd = 3.25,
  annualUnits = 1_000_000,
  jurisdiction = "california_2027",
  applyEcoModulation = true,
  carbonPricePerTonneUsd = 0
): SwapComparisonResult {
  const inc = evaluateFormatTco(
    incumbent,
    config,
    freightDistanceMiles,
    freightRatePerMileUsd,
    jurisdiction,
    applyEcoModulation,
    undefined,
    carbonPricePerTonneUsd
  );
  const alt = evaluateFormatTco(
    alternative,
    config,
    freightDistanceMiles,
    freightRatePerMileUsd,
    jurisdiction,
    applyEcoModulation,
    undefined,
    carbonPricePerTonneUsd
  );
  const breakeven = computeBreakevenFreightRadius(
    incumbent,
    alternative,
    config,
    freightRatePerMileUsd,
    jurisdiction,
    applyEcoModulation,
    carbonPricePerTonneUsd
  );

  const netSavingsPer1k = inc.landed_tco_per_1k - alt.landed_tco_per_1k;
  const annualEbitdaImpact = netSavingsPer1k * (annualUnits / 1000);
  const co2ReductionPer1k = inc.co2e_kg_per_1k - alt.co2e_kg_per_1k;
  const annualCo2Reduction = co2ReductionPer1k * (annualUnits / 1000);
  const co2ReductionPct =
    inc.co2e_kg_per_1k > 0 ? (co2ReductionPer1k / inc.co2e_kg_per_1k) * 100 : 0;

  return {
    incumbent: inc,
    alternative: alt,
    net_savings_per_1k: netSavingsPer1k,
    annual_ebitda_impact_usd: annualEbitdaImpact,
    co2e_reduction_kg_per_1k: co2ReductionPer1k,
    annual_co2e_reduction_kg: annualCo2Reduction,
    co2e_reduction_pct: co2ReductionPct,
    breakeven,
  };
}

export function buildDistanceSensitivityCurve(
  incumbent: PackagingFormatSpec,
  alternative: PackagingFormatSpec,
  config: EprConfig,
  distancesMiles: number[],
  freightRatePerMileUsd = 3.25,
  jurisdiction = "california_2027",
  applyEcoModulation = true,
  carbonPricePerTonneUsd = 0
) {
  return distancesMiles.map((dist) => {
    const inc = evaluateFormatTco(
      incumbent,
      config,
      dist,
      freightRatePerMileUsd,
      jurisdiction,
      applyEcoModulation,
      undefined,
      carbonPricePerTonneUsd
    );
    const alt = evaluateFormatTco(
      alternative,
      config,
      dist,
      freightRatePerMileUsd,
      jurisdiction,
      applyEcoModulation,
      undefined,
      carbonPricePerTonneUsd
    );
    return {
      distance_miles: dist,
      incumbent_tco_per_1k: inc.landed_tco_per_1k,
      alternative_tco_per_1k: alt.landed_tco_per_1k,
      net_savings_per_1k: inc.landed_tco_per_1k - alt.landed_tco_per_1k,
    };
  });
}

export function build2dTcoSensitivityGrid(
  incumbent: PackagingFormatSpec,
  alternative: PackagingFormatSpec,
  config: EprConfig,
  distancesMiles: number[],
  bomDeltasUsd: number[],
  freightRatePerMileUsd = 3.25,
  jurisdiction = "california_2027",
  applyEcoModulation = true,
  carbonPricePerTonneUsd = 0
) {
  return bomDeltasUsd.map((delta) => {
    const altMod: PackagingFormatSpec = {
      ...alternative,
      unit_bom_usd: Math.max(0, alternative.unit_bom_usd + delta),
    };
    const values = distancesMiles.map((dist) => {
      const inc = evaluateFormatTco(
        incumbent,
        config,
        dist,
        freightRatePerMileUsd,
        jurisdiction,
        applyEcoModulation,
        undefined,
        carbonPricePerTonneUsd
      );
      const alt = evaluateFormatTco(
        altMod,
        config,
        dist,
        freightRatePerMileUsd,
        jurisdiction,
        applyEcoModulation,
        undefined,
        carbonPricePerTonneUsd
      );
      return roundTo(inc.landed_tco_per_1k - alt.landed_tco_per_1k, 2);
    });
    return { bomDelta: roundTo(delta, 4), values };
  });
}

export function simulateMaterialMigration(
  financeRows: FinanceRow[],
  esgRows: EsgRow[],
  config: EprConfig,
  params: {
    sourceProductLine?: string;
    targetProductLine?: string;
    migrationPct?: number;
    bomCostDeltaPct?: number;
    weightRatio?: number;
    freightCubeSavingsPctOfOpex?: number;
    emissionsReductionPct?: number;
    jurisdiction?: string;
    applyEcoModulation?: boolean;
    coveredShare?: number;
  } = {}
): MigrationSimulationResult {
  const {
    sourceProductLine = "Plastic Containers",
    targetProductLine = "Paper Packaging",
    migrationPct = 50,
    bomCostDeltaPct = 6,
    weightRatio = 1.05,
    freightCubeSavingsPctOfOpex = 4,
    emissionsReductionPct = 40,
    jurisdiction = "california_2027",
    applyEcoModulation = true,
    coveredShare = 1.0,
  } = params;

  const baseEpr = calculatePortfolioEprExposure(
    financeRows,
    esgRows,
    config,
    jurisdiction,
    applyEcoModulation,
    undefined,
    coveredShare
  );

  const costsByLine = new Map<string, { cogs: number; opex: number }>();
  for (const r of financeRows) {
    const cur = costsByLine.get(r.product_line) ?? { cogs: 0, opex: 0 };
    cur.cogs += r.total_cost_of_goods;
    cur.opex += r.total_operating_cost;
    costsByLine.set(r.product_line, cur);
  }

  const lines = baseEpr.map((row) => {
    const c = costsByLine.get(row.product_line) ?? { cogs: 0, opex: 0 };
    return {
      ...row,
      total_cost_of_goods: c.cogs,
      total_operating_cost: c.opex,
      post_migration_epr_fee_usd: row.net_epr_fee_usd,
      post_migration_cogs_usd: c.cogs,
      post_migration_opex_usd: c.opex,
      post_migration_emissions_kg_co2: row.total_emissions_kg_co2,
      post_migration_profit_usd: row.post_epr_profit_usd,
    };
  });

  const m = migrationPct / 100;
  const srcLine = lines.find((l) => l.product_line === sourceProductLine);
  const tgtLine = lines.find((l) => l.product_line === targetProductLine);

  if (srcLine && m > 0) {
    const schedule = getSchedule(config, jurisdiction);
    const targetRate = tgtLine
      ? tgtLine.effective_rate_per_lb
      : schedule.base_rates_per_lb[targetProductLine] ?? 0.06;

    const migratedCogsBase = srcLine.total_cost_of_goods * m;
    const migratedOpexBase = srcLine.total_operating_cost * m;
    const migratedWeightLb = srcLine.covered_weight_lb * m;
    const migratedEmissionsBase = srcLine.total_emissions_kg_co2 * m;

    const cogsDelta = migratedCogsBase * (bomCostDeltaPct / 100);
    const opexDelta = -migratedOpexBase * (freightCubeSavingsPctOfOpex / 100);
    const migratedTargetEpr = migratedWeightLb * weightRatio * targetRate;
    const migratedPostEmissions = migratedEmissionsBase * (1 - emissionsReductionPct / 100);

    const remaining = 1 - m;
    const srcPreProfitRemaining = srcLine.total_profit_margin * remaining;
    const srcEprRemaining = srcLine.net_epr_fee_usd * remaining;

    srcLine.post_migration_epr_fee_usd = srcEprRemaining;
    srcLine.post_migration_cogs_usd = srcLine.total_cost_of_goods * remaining;
    srcLine.post_migration_opex_usd = srcLine.total_operating_cost * remaining;
    srcLine.post_migration_emissions_kg_co2 = srcLine.total_emissions_kg_co2 * remaining;
    srcLine.post_migration_profit_usd = srcPreProfitRemaining - srcEprRemaining;

    const migratedPreProfit = srcLine.total_profit_margin * m - cogsDelta - opexDelta;
    const migratedPostProfit = migratedPreProfit - migratedTargetEpr;

    if (tgtLine) {
      tgtLine.post_migration_epr_fee_usd += migratedTargetEpr;
      tgtLine.post_migration_cogs_usd += migratedCogsBase + cogsDelta;
      tgtLine.post_migration_opex_usd += migratedOpexBase + opexDelta;
      tgtLine.post_migration_emissions_kg_co2 += migratedPostEmissions;
      tgtLine.post_migration_profit_usd += migratedPostProfit;
    } else {
      lines.push({
        product_line: targetProductLine,
        total_weight_kg: 0,
        total_revenue: 0,
        total_profit_margin: 0,
        avg_recycled_material_pct: 0,
        avg_recycling_rate_pct: 75,
        total_emissions_kg_co2: 0,
        total_weight_lb: 0,
        covered_weight_lb: 0,
        base_rate_per_lb: targetRate,
        eco_mod_factor: 1,
        effective_rate_per_lb: targetRate,
        gross_epr_fee_usd: 0,
        net_epr_fee_usd: 0,
        eco_mod_savings_usd: 0,
        post_epr_profit_usd: 0,
        pre_epr_margin_pct: 0,
        post_epr_margin_pct: 0,
        epr_pct_of_revenue: 0,
        margin_compression_bps: 0,
        total_cost_of_goods: 0,
        total_operating_cost: 0,
        post_migration_epr_fee_usd: migratedTargetEpr,
        post_migration_cogs_usd: migratedCogsBase + cogsDelta,
        post_migration_opex_usd: migratedOpexBase + opexDelta,
        post_migration_emissions_kg_co2: migratedPostEmissions,
        post_migration_profit_usd: migratedPostProfit,
      });
    }
  }

  const sum = (fn: (l: (typeof lines)[number]) => number) =>
    lines.reduce((acc, l) => acc + fn(l), 0);

  const baseRev = sum((l) => l.total_revenue);
  const baseCogs = sum((l) => l.total_cost_of_goods);
  const baseOpex = sum((l) => l.total_operating_cost);
  const baseEprTotal = sum((l) => l.net_epr_fee_usd);
  const baseProfit = sum((l) => l.post_epr_profit_usd);
  const baseEmissions = sum((l) => l.total_emissions_kg_co2);

  const postCogs = sum((l) => l.post_migration_cogs_usd);
  const postOpex = sum((l) => l.post_migration_opex_usd);
  const postEpr = sum((l) => l.post_migration_epr_fee_usd);
  const postProfit = sum((l) => l.post_migration_profit_usd);
  const postEmissions = sum((l) => l.post_migration_emissions_kg_co2);

  const baseMarginPct = baseRev > 0 ? (baseProfit / baseRev) * 100 : 0;
  const postMarginPct = baseRev > 0 ? (postProfit / baseRev) * 100 : 0;

  const summaryPairs: [string, number, number][] = [
    ["Total Revenue ($)", baseRev, baseRev],
    ["Cost of Goods ($)", baseCogs, postCogs],
    ["Operating & Freight Cost ($)", baseOpex, postOpex],
    ["Statutory EPR Fee ($)", baseEprTotal, postEpr],
    ["Post-EPR Net Profit ($)", baseProfit, postProfit],
    ["Post-EPR Net Margin (%)", baseMarginPct, postMarginPct],
    ["Production Emissions (kg CO2e)", baseEmissions, postEmissions],
  ];

  return {
    summary_table: summaryPairs.map(([Metric, b, p]) => ({
      Metric,
      Baseline: roundTo(b, 2),
      "Post-Migration": roundTo(p, 2),
      Delta: roundTo(p - b, 2),
    })),
    metrics: {
      baseline_revenue_usd: baseRev,
      baseline_epr_fee_usd: baseEprTotal,
      post_migration_epr_fee_usd: postEpr,
      epr_fee_delta_usd: postEpr - baseEprTotal,
      cogs_delta_usd: postCogs - baseCogs,
      opex_delta_usd: postOpex - baseOpex,
      baseline_post_epr_profit_usd: baseProfit,
      post_migration_profit_usd: postProfit,
      net_ebitda_delta_usd: postProfit - baseProfit,
      baseline_post_epr_margin_pct: baseMarginPct,
      post_migration_margin_pct: postMarginPct,
      baseline_emissions_kg_co2: baseEmissions,
      post_migration_emissions_kg_co2: postEmissions,
      emissions_delta_kg_co2: postEmissions - baseEmissions,
    },
  };
}

export const SAMPLE_BOM_CSV = `sku,description,product_line,annual_units,unit_weight_kg,recycled_content_pct,recycling_rate_pct
SKU-101,EPS Insulated Cold Shipper 18L,EPS Foam / Non-Recyclable Laminate,250000,0.38,0,5
SKU-102,Molded Fiber Nestable Cooler 18L,Paper Packaging,250000,0.55,85,88
SKU-204,Rigid PP #5 Foodservice Tub 32oz,Plastic Containers,800000,0.045,10,35
SKU-309,PE Flexible Pouch 16oz,Flexible PE Film,600000,0.028,15,20
SKU-412,Corrugated Retail Case 12-pk,Paper Packaging,1200000,0.42,72,91
SKU-508,12oz Beverage Aluminum Can,Aluminum Cans,1500000,0.015,68,90`;

export function parseBomCsv(csvText: string): { rows: CustomBomRow[]; errors: string[] } {
  const lines = csvText
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0);
  if (lines.length < 2) {
    return {
      rows: [],
      errors: ["CSV must contain a header row and at least one SKU row."],
    };
  }

  const splitCsvLine = (line: string): string[] => {
    const out: string[] = [];
    let current = "";
    let inQuotes = false;
    for (let i = 0; i < line.length; i++) {
      const ch = line[i];
      if (ch === '"') {
        if (inQuotes && line[i + 1] === '"') {
          current += '"';
          i += 1;
        } else {
          inQuotes = !inQuotes;
        }
      } else if (ch === "," && !inQuotes) {
        out.push(current.trim());
        current = "";
      } else {
        current += ch;
      }
    }
    out.push(current.trim());
    return out;
  };

  const headers = splitCsvLine(lines[0]).map((h) => h.toLowerCase().trim());
  const required = [
    "sku",
    "product_line",
    "annual_units",
    "unit_weight_kg",
    "recycled_content_pct",
    "recycling_rate_pct",
  ];
  const missing = required.filter((col) => !headers.includes(col));
  if (missing.length > 0) {
    return {
      rows: [],
      errors: [`Missing required columns: ${missing.join(", ")}`],
    };
  }

  const idx = (col: string) => headers.indexOf(col);
  const rows: CustomBomRow[] = [];
  const errors: string[] = [];

  for (let i = 1; i < lines.length; i++) {
    const parts = splitCsvLine(lines[i]);
    if (parts.length < required.length) {
      errors.push(`Row ${i + 1}: expected at least ${required.length} columns.`);
      continue;
    }

    const sku = parts[idx("sku")];
    const description = idx("description") >= 0 ? parts[idx("description")] : sku;
    const productLine = parts[idx("product_line")];
    const annualUnits = Number(parts[idx("annual_units")]);
    const unitWeightKg = Number(parts[idx("unit_weight_kg")]);
    const pcr = Number(parts[idx("recycled_content_pct")]);
    const rr = Number(parts[idx("recycling_rate_pct")]);

    if (!sku || !productLine) {
      errors.push(`Row ${i + 1}: sku and product_line must be non-empty.`);
      continue;
    }
    if (
      !Number.isFinite(annualUnits) ||
      annualUnits <= 0 ||
      !Number.isFinite(unitWeightKg) ||
      unitWeightKg < 0
    ) {
      errors.push(`Row ${i + 1} (${sku}): invalid annual_units or unit_weight_kg.`);
      continue;
    }
    if (
      !Number.isFinite(pcr) ||
      pcr < 0 ||
      pcr > 100 ||
      !Number.isFinite(rr) ||
      rr < 0 ||
      rr > 100
    ) {
      errors.push(`Row ${i + 1} (${sku}): percentages must be between 0 and 100.`);
      continue;
    }

    rows.push({
      sku,
      description: description || sku,
      product_line: productLine,
      annual_units: annualUnits,
      unit_weight_kg: unitWeightKg,
      recycled_content_pct: pcr,
      recycling_rate_pct: rr,
    });
  }

  return { rows, errors };
}

export function evaluateCustomBomEpr(
  rows: CustomBomRow[],
  config: EprConfig,
  jurisdiction: string,
  applyEcoModulation = true
) {
  const schedule = getSchedule(config, jurisdiction);
  const skuRows = rows.map((row) => {
    const totalLb = row.annual_units * row.unit_weight_kg * KG_TO_LB;
    const baseRate = schedule.base_rates_per_lb[row.product_line] ?? 0.25;
    const { factor, effectiveRate } = resolveEffectiveRate(
      baseRate,
      row.product_line,
      row.recycled_content_pct,
      row.recycling_rate_pct,
      schedule,
      applyEcoModulation
    );
    const compFee =
      PLASTIC_EPR_CATEGORIES.has(row.product_line)
        ? row.annual_units * (schedule.component_fee_usd_per_unit ?? 0)
        : 0;
    const feeUsd = totalLb * effectiveRate + compFee;
    return {
      ...row,
      total_weight_lb: totalLb,
      base_rate_per_lb: baseRate,
      eco_mod_factor: factor,
      effective_rate_per_lb: effectiveRate,
      annual_fee_usd: feeUsd,
    };
  });

  const jurisdictionTotals = Object.values(config.schedules).map((sched) => {
    const total = rows.reduce((acc, row) => {
      const lb = row.annual_units * row.unit_weight_kg * KG_TO_LB;
      const rate = sched.base_rates_per_lb[row.product_line] ?? 0.25;
      const { effectiveRate } = resolveEffectiveRate(
        rate,
        row.product_line,
        row.recycled_content_pct,
        row.recycling_rate_pct,
        sched,
        applyEcoModulation
      );
      const compFee =
        PLASTIC_EPR_CATEGORIES.has(row.product_line)
          ? row.annual_units * (sched.component_fee_usd_per_unit ?? 0)
          : 0;
      return acc + lb * effectiveRate + compFee;
    }, 0);
    return { key: sched.key, label: sched.label, total_fee_usd: total };
  });

  return { skuRows, jurisdictionTotals };
}
