import fs from "fs";
import path from "path";
import { describe, expect, it } from "vitest";
import {
  calculatePortfolioEprExposure,
  comparePackagingSwap,
  computeBreakevenFreightRadius,
  computeEcoModulationFactor,
  evaluateCustomBomEpr,
  parseBomCsv,
  SAMPLE_BOM_CSV,
  simulateMaterialMigration,
} from "../eprEconomics";
import type { EprConfig, EsgRow, FinanceRow } from "../types";

const dataDir = path.resolve(__dirname, "../../../public/data");

function loadJson<T>(filename: string): T {
  return JSON.parse(fs.readFileSync(path.join(dataDir, filename), "utf-8")) as T;
}

describe("eprEconomics parity with Python reference", () => {
  const financeRows = loadJson<FinanceRow[]>("finance.json");
  const esgRows = loadJson<EsgRow[]>("esg.json");
  const eprConfig = loadJson<EprConfig>("epr_config.json");
  const parity = loadJson<{
    exposure_california_2027: Array<Record<string, number | string>>;
    exposure_oregon_2027: Array<Record<string, number | string>>;
    exposure_colorado_2027: Array<Record<string, number | string>>;
    swap_foam_to_fiber_600mi: {
      net_savings_per_1k: number;
      annual_ebitda_impact_usd: number;
      co2e_reduction_pct: number;
      incumbent: Record<string, number>;
      alternative: Record<string, number>;
    };
    breakeven_foam_to_fiber: {
      breakeven_miles: number | null;
      status: string;
    };
    migration_plastic_to_paper_50pct: {
      metrics: Record<string, number>;
    };
  }>("parity_vectors.json");

  it("computes eco-modulation boundaries consistently", () => {
    expect(computeEcoModulationFactor(30, 50)).toBeCloseTo(1.0, 6);
    expect(computeEcoModulationFactor(80, 75)).toBeCloseTo(0.85, 6);
    expect(computeEcoModulationFactor(20, 45)).toBeCloseTo(1.1, 6);
    expect(computeEcoModulationFactor(100, 95, 0.5, 0.1)).toBeCloseTo(0.75, 6);
  });

  it("matches Python portfolio EPR exposure on California 2027 and Oregon 2027 (incl. negative credits)", () => {
    const tsCa = calculatePortfolioEprExposure(financeRows, esgRows, eprConfig, "california_2027", true);
    expect(tsCa.length).toBe(parity.exposure_california_2027.length);

    for (const pyRow of parity.exposure_california_2027) {
      const match = tsCa.find((r) => r.product_line === pyRow.product_line);
      expect(match).toBeDefined();
      expect(match!.net_epr_fee_usd).toBeCloseTo(Number(pyRow.net_epr_fee_usd), 2);
      expect(match!.eco_mod_factor).toBeCloseTo(Number(pyRow.eco_mod_factor), 5);
      expect(match!.post_epr_margin_pct).toBeCloseTo(Number(pyRow.post_epr_margin_pct), 4);
    }

    const tsOr = calculatePortfolioEprExposure(
      financeRows,
      esgRows,
      eprConfig,
      "oregon_2027",
      true
    );
    for (const pyRow of parity.exposure_oregon_2027) {
      const match = tsOr.find((r) => r.product_line === pyRow.product_line);
      expect(match).toBeDefined();
      expect(match!.eco_mod_factor).toBeCloseTo(Number(pyRow.eco_mod_factor), 5);
      expect(match!.net_epr_fee_usd).toBeCloseTo(Number(pyRow.net_epr_fee_usd), 2);
    }
    const aluOr = tsOr.find((r) => r.product_line === "Aluminum Cans");
    expect(aluOr?.eco_mod_factor).toBe(1);
    expect(aluOr?.net_epr_fee_usd).toBeLessThan(0);
  });

  it("matches Python swap TCO and break-even freight radius", () => {
    const inc = eprConfig.archetypes.rigid_foam_shipper;
    const alt = eprConfig.archetypes.nestable_fiber_shipper;

    const swap = comparePackagingSwap(inc, alt, eprConfig, 600, 3.25, 1_000_000, "california_2027", true, 0);
    expect(swap.net_savings_per_1k).toBeCloseTo(parity.swap_foam_to_fiber_600mi.net_savings_per_1k, 4);
    expect(swap.annual_ebitda_impact_usd).toBeCloseTo(
      parity.swap_foam_to_fiber_600mi.annual_ebitda_impact_usd,
      2
    );
    expect(swap.co2e_reduction_pct).toBeCloseTo(parity.swap_foam_to_fiber_600mi.co2e_reduction_pct, 4);

    const be = computeBreakevenFreightRadius(inc, alt, eprConfig, 3.25, "california_2027", true);
    expect(be.status).toBe(parity.breakeven_foam_to_fiber.status);
    expect(be.breakeven_miles).toBe(parity.breakeven_foam_to_fiber.breakeven_miles);
  });

  it("matches Python 50% Plastic-to-Paper migration simulation", () => {
    const sim = simulateMaterialMigration(financeRows, esgRows, eprConfig, {
      sourceProductLine: "Plastic Containers",
      targetProductLine: "Paper Packaging",
      migrationPct: 50,
      bomCostDeltaPct: 6,
      weightRatio: 1.05,
      freightCubeSavingsPctOfOpex: 4,
      emissionsReductionPct: 40,
      jurisdiction: "california_2027",
      applyEcoModulation: true,
      coveredShare: 1.0,
    });

    const pyMetrics = parity.migration_plastic_to_paper_50pct.metrics;
    expect(sim.metrics.epr_fee_delta_usd).toBeCloseTo(pyMetrics.epr_fee_delta_usd, 2);
    expect(sim.metrics.net_ebitda_delta_usd).toBeCloseTo(pyMetrics.net_ebitda_delta_usd, 2);
    expect(sim.metrics.post_migration_margin_pct).toBeCloseTo(pyMetrics.post_migration_margin_pct, 4);
    expect(sim.metrics.emissions_delta_kg_co2).toBeCloseTo(pyMetrics.emissions_delta_kg_co2, 2);
  });

  it("parses valid custom BOM CSV, rejects invalid CSVs, and evaluates across states", () => {
    const { rows, errors } = parseBomCsv(SAMPLE_BOM_CSV);
    expect(errors).toEqual([]);
    expect(rows.length).toBe(6);

    const evaluated = evaluateCustomBomEpr(rows, eprConfig, "colorado_2027", true);
    expect(evaluated.skuRows.length).toBe(6);
    expect(evaluated.jurisdictionTotals.length).toBe(6);
    expect(evaluated.skuRows[0].annual_fee_usd).toBeGreaterThan(evaluated.skuRows[1].annual_fee_usd);
    expect(evaluated.skuRows[0].eco_mod_factor).toBe(1);

    const evalCa = evaluateCustomBomEpr(rows, eprConfig, "california_2027", true);
    // CA isolates +$0.29/lb flat plastic surcharge and adds $0.001/component fee
    const ppRowCa = evalCa.skuRows.find((r) => r.sku === "SKU-204")!;
    expect(ppRowCa.effective_rate_per_lb).toBeCloseTo(0.29 + (0.43 - 0.29) * 1.1, 5);
    expect(ppRowCa.annual_fee_usd).toBeCloseTo(
      ppRowCa.total_weight_lb * ppRowCa.effective_rate_per_lb + ppRowCa.annual_units * 0.001,
      2
    );

    const badHeaders = parseBomCsv("sku,weight\nA,1.0");
    expect(badHeaders.rows.length).toBe(0);
    expect(badHeaders.errors[0]).toContain("Missing required columns");

    const badValues = parseBomCsv(
      "sku,product_line,annual_units,unit_weight_kg,recycled_content_pct,recycling_rate_pct\nX,Paper Packaging,-10,0.5,50,80"
    );
    expect(badValues.rows.length).toBe(0);
    expect(badValues.errors.length).toBe(1);
  });
});
