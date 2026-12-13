import fs from "fs";
import path from "path";
import { describe, expect, it } from "vitest";
import { calculateCpgEprExposure, computeEmfConsistentTrend } from "../realBenchmarks";
import type { EmfDataset, EpaDataset, ResinEprRatesConfig, SecDataset } from "../realTypes";

const realDir = path.resolve(__dirname, "../../../public/data/real");

function loadReal<T>(filename: string): T {
  return JSON.parse(fs.readFileSync(path.join(realDir, filename), "utf-8")) as T;
}

describe("real public datasets & CPG EPR math", () => {
  const emf = loadReal<EmfDataset>("emf_cpg.json");
  const sec = loadReal<SecDataset>("sec_financials.json");
  const epa = loadReal<EpaDataset>("epa_facilities.json");
  const resinRates = loadReal<ResinEprRatesConfig>("resin_epr_rates.json");

  it("loads non-empty validated public datasets", () => {
    expect(emf.company_count).toBeGreaterThanOrEqual(60);
    expect(sec.company_count).toBe(22);
    expect(epa.facility_count).toBe(305);
    expect(epa.latest_year).toBe(2023);
  });

  it("matches Python reference calculation on real CPG cohorts across 2027 CAA schedules", () => {
    const resCa = calculateCpgEprExposure(
      emf.companies,
      sec.companies,
      resinRates,
      "california_2027",
      30,
      true,
      true
    );
    const koCa = resCa.find((r) => r.ticker === "KO")!;
    const mdlzCa = resCa.find((r) => r.ticker === "MDLZ")!;
    expect(koCa).toBeDefined();
    expect(mdlzCa).toBeDefined();
    expect(koCa.method).toBe("17-Resin Mix");
    expect(koCa.weighted_base_rate_per_lb).toBeGreaterThanOrEqual(0.4);
    expect(koCa.weighted_base_rate_per_lb).toBeLessThanOrEqual(0.42);
    expect(koCa.effective_rate_per_lb).toBeCloseTo(koCa.weighted_base_rate_per_lb, 3);
    const modulatedCa = resCa.filter((r) => r.eco_mod_factor < 0.99);
    expect(modulatedCa.length).toBeGreaterThan(0);
    for (const r of modulatedCa) {
      expect(r.effective_rate_per_lb).toBeGreaterThan(0.29);
      expect(r.eco_mod_factor).toBeGreaterThan(0.85);
    }
    expect(koCa.modeled_epr_fee_usd).toBeGreaterThan(800_000_000);
    expect(mdlzCa.method).toBe("Blended Plastic");
    expect(mdlzCa.weighted_base_rate_per_lb).toBe(0.46);
    const wmtCa = resCa.find((r) => r.ticker === "WMT")!;
    expect(wmtCa.latest_year).toBe(2022);
    expect(wmtCa.fiscal_year).toBe(2022);

    // Colorado 2027 penalizes Target flexible film at >3x Coca-Cola's PET bottle $/lb
    const resCo = calculateCpgEprExposure(
      emf.companies,
      sec.companies,
      resinRates,
      "colorado_2027",
      30,
      true,
      true
    );
    const koCo = resCo.find((r) => r.ticker === "KO")!;
    const tgtCo = resCo.find((r) => r.ticker === "TGT")!;
    expect(koCo.weighted_base_rate_per_lb).toBeCloseTo(0.18, 2);
    expect(koCo.eco_mod_factor).toBe(1);
    expect(tgtCo.weighted_base_rate_per_lb).toBeGreaterThan(koCo.weighted_base_rate_per_lb * 3);

    // Oregon 2027 final net fees are lower than CA 2027 all-in for Coca-Cola
    const resOr = calculateCpgEprExposure(
      emf.companies,
      sec.companies,
      resinRates,
      "oregon_2027",
      30,
      true,
      true
    );
    const koOr = resOr.find((r) => r.ticker === "KO")!;
    expect(koOr.weighted_base_rate_per_lb).toBeCloseTo(0.19, 2);
    expect(koCa.modeled_epr_fee_usd).toBeGreaterThan(koOr.modeled_epr_fee_usd);
  });

  it("computes the 2018-2025 consistent EMF cohort volume paradox trend", () => {
    const trend = computeEmfConsistentTrend(emf.companies);
    expect(trend.companyCount).toBeGreaterThanOrEqual(20);
    expect(trend.years).toHaveLength(8);
    expect(trend.weightChangePct).toBeGreaterThan(0);
    expect(trend.pcr2025).toBeGreaterThan(trend.pcr2018 * 2.5);
  });
});
