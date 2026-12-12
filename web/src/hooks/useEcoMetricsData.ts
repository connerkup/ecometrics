import { useCallback, useEffect, useState } from "react";
import type { CatalogData, EprConfig, EsgRow, FinanceRow, SupplyChainRow } from "@/lib/types";

export interface EcoMetricsDataset {
  finance: FinanceRow[];
  esg: EsgRow[];
  supplyChain: SupplyChainRow[];
  eprConfig: EprConfig;
  catalog: CatalogData;
}

interface UseEcoMetricsDataState {
  data: EcoMetricsDataset | null;
  loading: boolean;
  error: string | null;
  reload: () => void;
}

async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`Failed to fetch ${url} (${res.status})`);
  }
  return (await res.json()) as T;
}

export function useEcoMetricsData(): UseEcoMetricsDataState {
  const [data, setData] = useState<EcoMetricsDataset | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [finance, esg, supplyChain, eprConfig, catalog] = await Promise.all([
        fetchJson<FinanceRow[]>("/data/finance.json"),
        fetchJson<EsgRow[]>("/data/esg.json"),
        fetchJson<SupplyChainRow[]>("/data/supply_chain.json"),
        fetchJson<EprConfig>("/data/epr_config.json"),
        fetchJson<CatalogData>("/data/catalog.json"),
      ]);
      setData({ finance, esg, supplyChain, eprConfig, catalog });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load EcoMetrics datasets.");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  return { data, loading, error, reload: () => void load() };
}
