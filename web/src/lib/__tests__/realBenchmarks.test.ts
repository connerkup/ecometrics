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
    expect(epa.facility_count).toBeGreaterThanOrEqual(300);
    expect(epa.latest_year).toBe(2023);
  });

  it("matches Python reference calculation on real CPG cohorts", () => {
    const resOr = calculateCpgEprExposure(
      emf.companies,
      sec.companies,
      resinRates,
      "oregon_2026",
      30,
      true,
      true
    );
    const ko = resOr.find((r) => r.ticker === "KO");
    const pep = resOr.find((r) => r.ticker === "PEP");
    const mdlz = resOr.find((r) => r.ticker === "MDLZ");

    expect(ko).toBeDefined();
    expect(pep).toBeDefined();
    expect(mdlz).toBeDefined();
    expect(ko!.method).toBe("17-Resin Mix");
    expect(ko!.weighted_base_rate_per_lb).toBeGreaterThanOrEqual(0.23);
    expect(ko!.weighted_base_rate_per_lb).toBeLessThanOrEqual(0.25);
    expect(ko!.modeled_epr_fee_usd).toBeGreaterThan(500_000_000);
    expect(mdlz!.method).toBe("Blended Plastic");
    expect(mdlz!.weighted_base_rate_per_lb).toBe(0.38);

    // California modeled fees exceed Colorado baseline for Coca-Cola
    const resCa = calculateCpgEprExposure(
      emf.companies,
      sec.companies,
      resinRates,
      "california_sb54_est",
      30,
      true,
      true
    );
    const koCa = resCa.find((r) => r.ticker === "KO")!;
    expect(koCa.modeled_epr_fee_usd).toBeGreaterThan(ko!.modeled_epr_fee_usd);
  });

  it("computes the 2018-2025 consistent EMF cohort volume paradox trend", () => {
    const trend = computeEmfConsistentTrend(emf.companies);
    expect(trend.companyCount).toBeGreaterThanOrEqual(20);
    expect(trend.years).toHaveLength(8);
    expect(trend.weightChangePct).toBeGreaterThan(0);
    expect(trend.pcr2025).toBeGreaterThan(trend.pcr2018 * 2.5);
  });
});
