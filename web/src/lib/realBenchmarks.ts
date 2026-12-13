import { computeEcoModulationFactor, KG_TO_LB } from "./eprEconomics";
import type {
  CpgEprExposureRow,
  EmfCompanyRow,
  ResinEprRatesConfig,
  SecCompanyRow,
} from "./realTypes";

function clamp(val: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, val));
}

function roundTo(val: number, decimals: number): number {
  const factor = 10 ** decimals;
  return Math.round(val * factor) / factor;
}

export function calculateCpgEprExposure(
  emfCompanies: EmfCompanyRow[],
  secCompanies: SecCompanyRow[],
  resinRates: ResinEprRatesConfig,
  jurisdiction = "california_2027",
  coveredSharePct = 30.0,
  applyEcoMod = true,
  useResinMix = true
): CpgEprExposureRow[] {
  const schedule = resinRates.schedules[jurisdiction];
  if (!schedule) {
    throw new Error(`Unknown jurisdiction '${jurisdiction}'`);
  }
  const rates = schedule.rates_per_lb;
  const blendedRate = rates.blended_plastic;

  const secLatestByTicker = new Map<
    string,
    {
      fiscal_year: number;
      revenue_usd: number | null;
      operating_income_usd: number | null;
      filing_url: string;
    }
  >();
  const secByTickerYear = new Map<
    string,
    {
      fiscal_year: number;
      revenue_usd: number | null;
      operating_income_usd: number | null;
      filing_url: string;
    }
  >();

  for (const comp of secCompanies) {
    if (!comp.annuals.length) continue;
    const sortedAnnuals = [...comp.annuals].sort((a, b) => a.fiscal_year - b.fiscal_year);
    const latest = sortedAnnuals.at(-1);
    if (!latest) continue;
    secLatestByTicker.set(comp.ticker, {
      fiscal_year: latest.fiscal_year,
      revenue_usd: latest.revenue_usd,
      operating_income_usd: latest.operating_income_usd,
      filing_url: comp.filing_url,
    });
    for (const ann of sortedAnnuals) {
      secByTickerYear.set(`${comp.ticker}:${ann.fiscal_year}`, {
        fiscal_year: ann.fiscal_year,
        revenue_usd: ann.revenue_usd,
        operating_income_usd: ann.operating_income_usd,
        filing_url: comp.filing_url,
      });
    }
  }

  const share = clamp(coveredSharePct / 100.0, 0, 1);
  const rows: CpgEprExposureRow[] = [];

  for (const c of emfCompanies) {
    const totalMt = c.latest_weight_mt;
    if (!Number.isFinite(totalMt) || totalMt <= 0) continue;

    const coveredMt = totalMt * share;
    const coveredLb = coveredMt * 1000.0 * KG_TO_LB;
    const portDisclosed = Boolean(c.portfolio_disclosed && c.resin_mix);

    let weightedRate = blendedRate;
    let method: "17-Resin Mix" | "Blended Plastic" = "Blended Plastic";

    if (useResinMix && portDisclosed && c.resin_mix) {
      let sum = 0;
      for (const b of resinRates.buckets) {
        const pct = c.resin_mix[b.key] ?? 0;
        const rate = rates[b.rate_key] ?? blendedRate;
        sum += (pct / 100.0) * rate;
      }
      weightedRate = sum;
      method = "17-Resin Mix";
    }

    const pcrPct = c.latest_pcr_pct ?? 0;
    const recyclabilityProxy = c.latest_d4r_pct ?? c.latest_recyclable_pct ?? 50.0;
    const rawEco =
      applyEcoMod &&
      weightedRate > 0 &&
      jurisdiction !== "colorado_2027" &&
      jurisdiction !== "washington_2027_early"
        ? computeEcoModulationFactor(pcrPct, recyclabilityProxy)
        : 1.0;
    const fixedSurcharge =
      jurisdiction === "california_2027"
        ? 0.29
        : jurisdiction === "multi_state_us_mix"
          ? 0.2303
          : 0.0;
    let ecoMod = rawEco;
    let effRate = weightedRate * rawEco;
    if (fixedSurcharge > 0 && weightedRate > 0 && rawEco !== 1.0) {
      const nonMod = Math.min(weightedRate, fixedSurcharge);
      effRate = nonMod + Math.max(0, weightedRate - nonMod) * rawEco;
      ecoMod = effRate / weightedRate;
    }
    const feeUsd = coveredLb * effRate;

    const fin = c.ticker
      ? (secByTickerYear.get(`${c.ticker}:${c.latest_year}`) ?? secLatestByTicker.get(c.ticker))
      : undefined;
    const revUsd = fin?.revenue_usd ?? null;
    const opUsd = fin?.operating_income_usd ?? null;

    const eprBps = revUsd && revUsd > 0 ? (feeUsd / revUsd) * 10000.0 : null;
    const eprPctOp = opUsd && opUsd > 0 ? (feeUsd / opUsd) * 100.0 : null;

    rows.push({
      company_name: c.company_name,
      category: c.category,
      sector: c.sector,
      hq: c.hq,
      ticker: c.ticker,
      sec_cohort: c.sec_cohort,
      latest_year: c.latest_year,
      total_weight_mt: roundTo(totalMt, 1),
      covered_weight_mt: roundTo(coveredMt, 1),
      covered_weight_lb: roundTo(coveredLb, 1),
      latest_pcr_pct: roundTo(pcrPct, 2),
      latest_d4r_pct: c.latest_d4r_pct !== null ? roundTo(c.latest_d4r_pct, 2) : null,
      portfolio_disclosed: portDisclosed,
      method,
      weighted_base_rate_per_lb: roundTo(weightedRate, 4),
      eco_mod_factor: roundTo(ecoMod, 4),
      effective_rate_per_lb: roundTo(effRate, 4),
      modeled_epr_fee_usd: roundTo(feeUsd, 2),
      fiscal_year: fin?.fiscal_year ?? null,
      revenue_usd: revUsd,
      operating_income_usd: opUsd,
      epr_bps_of_revenue: eprBps !== null ? roundTo(eprBps, 2) : null,
      epr_pct_of_op_income: eprPctOp !== null ? roundTo(eprPctOp, 2) : null,
      filing_url: fin?.filing_url ?? null,
    });
  }

  rows.sort((a, b) => b.modeled_epr_fee_usd - a.modeled_epr_fee_usd);
  return rows;
}

export interface EmfCohortYearPoint {
  year: number;
  totalWeightMt: number;
  weightedPcrPct: number;
}

export interface EmfConsistentTrendResult {
  companyCount: number;
  years: EmfCohortYearPoint[];
  weightChangePct: number;
  pcr2018: number;
  pcr2025: number;
}

export function computeEmfConsistentTrend(companies: EmfCompanyRow[]): EmfConsistentTrendResult {
  const consistent = companies.filter((c) => {
    const h2018 = c.history.find((h) => h.year === 2018);
    const h2025 = c.history.find((h) => h.year === 2025);
    return (
      h2018?.weight_mt !== null &&
      h2018?.weight_mt !== undefined &&
      h2018.weight_mt > 0 &&
      h2025?.weight_mt !== null &&
      h2025?.weight_mt !== undefined &&
      h2025.weight_mt > 0
    );
  });

  const years: EmfCohortYearPoint[] = [];
  for (let yr = 2018; yr <= 2025; yr += 1) {
    let totalW = 0;
    let pcrWeightedSum = 0;
    for (const c of consistent) {
      const pt = c.history.find((h) => h.year === yr);
      if (pt?.weight_mt && pt.weight_mt > 0) {
        totalW += pt.weight_mt;
        pcrWeightedSum += pt.weight_mt * (pt.pcr_pct ?? 0);
      }
    }
    years.push({
      year: yr,
      totalWeightMt: Math.round(totalW),
      weightedPcrPct: totalW > 0 ? roundTo(pcrWeightedSum / totalW, 1) : 0,
    });
  }

  const y18 = years[0];
  const y25 = years[years.length - 1];
  const weightChangePct =
    y18 && y25 && y18.totalWeightMt > 0
      ? roundTo(((y25.totalWeightMt - y18.totalWeightMt) / y18.totalWeightMt) * 100, 1)
      : 0;

  return {
    companyCount: consistent.length,
    years,
    weightChangePct,
    pcr2018: y18?.weightedPcrPct ?? 0,
    pcr2025: y25?.weightedPcrPct ?? 0,
  };
}
