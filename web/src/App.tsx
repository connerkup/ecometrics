import { useEffect, useState } from "react";
import { AppShell, NAV_ITEMS, type ViewId } from "@/components/layout/AppShell";
import { Button } from "@/components/ui/button";
import { useRealData } from "@/hooks/useRealData";
import { ConvertersView } from "@/views/ConvertersView";
import { CpgEprView } from "@/views/CpgEprView";
import { FacilitiesView } from "@/views/FacilitiesView";
import { OverviewView } from "@/views/OverviewView";
import { SourcesView } from "@/views/SourcesView";
import { TcoBomView, type TcoTabId } from "@/views/TcoBomView";

const VALID_VIEWS = new Set<ViewId>(NAV_ITEMS.map((i) => i.id));
const VALID_TCO_TABS = new Set<TcoTabId>(["swap", "custom-bom"]);

function readInitialView(): ViewId {
  if (typeof window === "undefined") return "overview";
  const params = new URLSearchParams(window.location.search);
  const raw = params.get("view");
  const tab = params.get("tab");
  if (raw === "home") return "overview";
  if (raw === "data-browser") return "sources";
  if (raw === "epr") {
    return tab === "swap" || tab === "custom-bom" ? "tco-bom" : "cpg-epr";
  }
  return raw && VALID_VIEWS.has(raw as ViewId) ? (raw as ViewId) : "overview";
}

function readInitialTcoTab(): TcoTabId {
  if (typeof window === "undefined") return "swap";
  const raw = new URLSearchParams(window.location.search).get("tab") as TcoTabId | null;
  return raw && VALID_TCO_TABS.has(raw) ? raw : "swap";
}

export function App() {
  const [activeView, setActiveView] = useState<ViewId>(readInitialView);
  const [activeTcoTab, setActiveTcoTab] = useState<TcoTabId>(readInitialTcoTab);
  const { data, loading, error, reload } = useRealData();

  useEffect(() => {
    const onPopState = () => {
      setActiveView(readInitialView());
      setActiveTcoTab(readInitialTcoTab());
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const navigate = (view: ViewId, tcoTab?: TcoTabId) => {
    setActiveView(view);
    const url = new URL(window.location.href);
    url.searchParams.set("view", view);
    if (view === "tco-bom") {
      const nextTab = tcoTab ?? activeTcoTab;
      setActiveTcoTab(nextTab);
      url.searchParams.set("tab", nextTab);
    } else {
      url.searchParams.delete("tab");
    }
    window.history.pushState({}, "", url.toString());
  };

  const handleTcoTabChange = (tab: TcoTabId) => {
    setActiveTcoTab(tab);
    const url = new URL(window.location.href);
    url.searchParams.set("view", "tco-bom");
    url.searchParams.set("tab", tab);
    window.history.pushState({}, "", url.toString());
  };

  return (
    <AppShell activeView={activeView} onSelectView={(v) => navigate(v)}>
      {loading && (
        <div role="status" aria-busy="true" className="space-y-5">
          <div className="h-7 w-48 rounded bg-slate-100 animate-pulse" />
          <div className="h-20 border-y border-slate-200 bg-slate-50/70 animate-pulse" />
          <div className="h-80 rounded-md border border-slate-200 bg-white animate-pulse" />
        </div>
      )}

      {!loading && error && (
        <div role="alert" className="rounded-md border border-red-200 bg-red-50 p-5 space-y-3">
          <div className="text-sm font-semibold text-red-900">Unable to load EcoMetrics public datasets</div>
          <p className="text-xs text-red-700">{error}</p>
          <Button variant="outline" size="sm" onClick={reload}>
            Retry
          </Button>
        </div>
      )}

      {!loading && !error && data && (
        <>
          {activeView === "overview" && (
            <OverviewView
              emf={data.emf}
              sec={data.sec}
              epa={data.epa}
              resinRates={data.resinRates}
              caaSchedules={data.caaSchedules}
              epaFate={data.epaFate}
              downstream={data.downstream}
              policy={data.policy}
              composite={data.composite}
              onNavigate={navigate}
            />
          )}
          {activeView === "cpg-epr" && (
            <CpgEprView
              emf={data.emf}
              sec={data.sec}
              resinRates={data.resinRates}
              caaSchedules={data.caaSchedules}
              composite={data.composite}
              onNavigate={navigate}
            />
          )}
          {activeView === "converters" && (
            <ConvertersView
              sec={data.sec}
              wasteOperators={data.downstream.sec_waste_operators}
              onNavigate={navigate}
            />
          )}
          {activeView === "facilities" && (
            <FacilitiesView
              epa={data.epa}
              ghgrpWaste={data.downstream.epa_ghgrp_waste}
              warmV16={data.downstream.epa_warm_v16}
              onNavigate={navigate}
            />
          )}
          {activeView === "tco-bom" && (
            <TcoBomView
              eprConfig={data.eprConfig}
              activeTab={activeTcoTab}
              onTabChange={handleTcoTabChange}
              onNavigate={navigate}
            />
          )}
          {activeView === "sources" && (
            <SourcesView catalog={data.catalog} resinRates={data.resinRates} />
          )}
        </>
      )}
    </AppShell>
  );
}

export default App;
