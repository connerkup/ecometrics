import { useCallback, useEffect, useState } from "react";
import type {
  CaaEprSchedulesDataset,
  CompositeMetricsDataset,
  DownstreamEconomicsDataset,
  EmfDataset,
  EpaDataset,
  EpaPackagingFateDataset,
  PoliticalEconomyDataset,
  ResinEprRatesConfig,
  SecDataset,
  SourcesCatalog,
} from "@/lib/realTypes";
import type { EprConfig } from "@/lib/types";

export interface RealDataBundle {
  emf: EmfDataset;
  sec: SecDataset;
  epa: EpaDataset;
  resinRates: ResinEprRatesConfig;
  caaSchedules: CaaEprSchedulesDataset;
  catalog: SourcesCatalog;
  eprConfig: EprConfig;
  epaFate: EpaPackagingFateDataset;
  downstream: DownstreamEconomicsDataset;
  policy: PoliticalEconomyDataset;
  composite: CompositeMetricsDataset;
}

async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Failed to fetch ${url} (${res.status} ${res.statusText})`);
  }
  return (await res.json()) as T;
}

export function useRealData() {
  const [data, setData] = useState<RealDataBundle | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const meta = import.meta as unknown as { env?: { BASE_URL?: string } };
      const base = meta.env?.BASE_URL ?? "/";
      const [
        emf,
        sec,
        epa,
        resinRates,
        caaSchedules,
        catalog,
        eprConfig,
        epaFate,
        downstream,
        policy,
        composite,
      ] = await Promise.all([
        fetchJson<EmfDataset>(`${base}data/real/emf_cpg.json`),
        fetchJson<SecDataset>(`${base}data/real/sec_financials.json`),
        fetchJson<EpaDataset>(`${base}data/real/epa_facilities.json`),
        fetchJson<ResinEprRatesConfig>(`${base}data/real/resin_epr_rates.json`),
        fetchJson<CaaEprSchedulesDataset>(`${base}data/real/caa_epr_schedules.json`),
        fetchJson<SourcesCatalog>(`${base}data/real/sources_catalog.json`),
        fetchJson<EprConfig>(`${base}data/epr_config.json`),
        fetchJson<EpaPackagingFateDataset>(`${base}data/real/epa_packaging_fate.json`),
        fetchJson<DownstreamEconomicsDataset>(`${base}data/real/downstream_economics.json`),
        fetchJson<PoliticalEconomyDataset>(`${base}data/real/political_economy.json`),
        fetchJson<CompositeMetricsDataset>(`${base}data/real/composite_metrics.json`),
      ]);
      setData({
        emf,
        sec,
        epa,
        resinRates,
        caaSchedules,
        catalog,
        eprConfig,
        epaFate,
        downstream,
        policy,
        composite,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load real public datasets");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  return { data, loading, error, reload: load };
}
