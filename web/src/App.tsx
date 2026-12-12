import { useEffect, useState } from "react";
import { AppShell, NAV_ITEMS, type ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { useEcoMetricsData } from "@/hooks/useEcoMetricsData";
import { CommandCenterView } from "@/views/CommandCenterView";
import { CustomerView } from "@/views/CustomerView";
import { DataBrowserView } from "@/views/DataBrowserView";
import { EprTcoView, type EprTabId } from "@/views/EprTcoView";
import { EsgView } from "@/views/EsgView";
import { FinanceView } from "@/views/FinanceView";
import { ForecastingView } from "@/views/ForecastingView";
import { OverviewView } from "@/views/OverviewView";
import { SupplyChainView } from "@/views/SupplyChainView";

const VALID_VIEWS = new Set<ViewId>(NAV_ITEMS.map((i) => i.id));
const VALID_EPR_TABS = new Set<EprTabId>(["exposure", "swap", "migration", "custom-bom"]);

function readInitialView(): ViewId {
  if (typeof window === "undefined") return "home";
  const raw = new URLSearchParams(window.location.search).get("view") as ViewId | null;
  return raw && VALID_VIEWS.has(raw) ? raw : "home";
}

function readInitialEprTab(): EprTabId {
  if (typeof window === "undefined") return "exposure";
  const raw = new URLSearchParams(window.location.search).get("tab") as EprTabId | null;
  return raw && VALID_EPR_TABS.has(raw) ? raw : "exposure";
}

export function App() {
  const [activeView, setActiveView] = useState<ViewId>(readInitialView);
  const [activeEprTab, setActiveEprTab] = useState<EprTabId>(readInitialEprTab);
  const { data, loading, error, reload } = useEcoMetricsData();

  useEffect(() => {
    const onPopState = () => {
      setActiveView(readInitialView());
      setActiveEprTab(readInitialEprTab());
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const navigate = (view: ViewId, eprTab?: EprTabId) => {
    setActiveView(view);
    const url = new URL(window.location.href);
    url.searchParams.set("view", view);
    if (view === "epr") {
      const nextTab = eprTab ?? activeEprTab;
      setActiveEprTab(nextTab);
      url.searchParams.set("tab", nextTab);
    } else {
      url.searchParams.delete("tab");
    }
    window.history.pushState({}, "", url.toString());
  };

  const handleEprTabChange = (tab: EprTabId) => {
    setActiveEprTab(tab);
    const url = new URL(window.location.href);
    url.searchParams.set("view", "epr");
    url.searchParams.set("tab", tab);
    window.history.pushState({}, "", url.toString());
  };

  return (
    <AppShell activeView={activeView} onSelectView={(v) => navigate(v)}>
      {loading && (
        <div role="status" aria-busy="true" className="space-y-4">
          <div className="h-8 w-64 rounded bg-slate-200 animate-pulse" />
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
            {Array.from({ length: 4 }).map((_, idx) => (
              <div key={idx} className="h-24 rounded-lg border border-slate-200 bg-white animate-pulse" />
            ))}
          </div>
          <div className="h-80 rounded-lg border border-slate-200 bg-white animate-pulse" />
        </div>
      )}

      {!loading && error && (
        <div role="alert" className="rounded-lg border border-red-200 bg-red-50 p-6 space-y-3">
          <div className="text-sm font-semibold text-red-900">Unable to load EcoMetrics warehouse data</div>
          <p className="text-xs text-red-700">{error}</p>
          <Button variant="outline" size="sm" onClick={reload}>
            Retry
          </Button>
        </div>
      )}

      {!loading && !error && data && (
        <>
          {activeView === "home" && (
            <CommandCenterView
              finance={data.finance}
              esg={data.esg}
              eprConfig={data.eprConfig}
              catalog={data.catalog}
              onNavigate={navigate}
            />
          )}
          {activeView === "epr" && (
            <EprTcoView
              finance={data.finance}
              esg={data.esg}
              eprConfig={data.eprConfig}
              activeTab={activeEprTab}
              onTabChange={handleEprTabChange}
            />
          )}
          {activeView === "overview" && (
            <OverviewView finance={data.finance} esg={data.esg} supplyChain={data.supplyChain} />
          )}
          {activeView === "esg" && <EsgView esg={data.esg} />}
          {activeView === "finance" && <FinanceView finance={data.finance} />}
          {activeView === "supply-chain" && <SupplyChainView supplyChain={data.supplyChain} />}
          {activeView === "customers" && <CustomerView finance={data.finance} />}
          {activeView === "forecasting" && (
            <ForecastingView finance={data.finance} esg={data.esg} />
          )}
          {activeView === "data-browser" && <DataBrowserView catalog={data.catalog} />}
        </>
      )}
    </AppShell>
  );
}

export default App;
