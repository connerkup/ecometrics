// @vitest-environment jsdom
import fs from "fs";
import path from "path";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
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
import { ConvertersView } from "@/views/ConvertersView";
import { CpgEprView } from "@/views/CpgEprView";
import { FacilitiesView } from "@/views/FacilitiesView";
import { OverviewView } from "@/views/OverviewView";
import { SourcesView } from "@/views/SourcesView";
import { TcoBomView } from "@/views/TcoBomView";

vi.mock("@/components/charts/EChart", () => ({
  EChart: ({ ariaLabel }: { ariaLabel?: string }) => (
    <div data-testid="mock-echart">{ariaLabel ?? "chart"}</div>
  ),
}));

if (typeof globalThis.ResizeObserver === "undefined") {
  globalThis.ResizeObserver = class ResizeObserver {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
}

const dataDir = path.resolve(__dirname, "../../../public/data");

function loadJson<T>(relPath: string): T {
  return JSON.parse(fs.readFileSync(path.join(dataDir, relPath), "utf-8")) as T;
}

describe("Real-data views smoke render", () => {
  afterEach(() => {
    cleanup();
  });
  const emf = loadJson<EmfDataset>("real/emf_cpg.json");
  const sec = loadJson<SecDataset>("real/sec_financials.json");
  const epa = loadJson<EpaDataset>("real/epa_facilities.json");
  const resinRates = loadJson<ResinEprRatesConfig>("real/resin_epr_rates.json");
  const caaSchedules = loadJson<CaaEprSchedulesDataset>("real/caa_epr_schedules.json");
  const catalog = loadJson<SourcesCatalog>("real/sources_catalog.json");
  const eprConfig = loadJson<EprConfig>("epr_config.json");
  const epaFate = loadJson<EpaPackagingFateDataset>("real/epa_packaging_fate.json");
  const downstream = loadJson<DownstreamEconomicsDataset>("real/downstream_economics.json");
  const policy = loadJson<PoliticalEconomyDataset>("real/political_economy.json");
  const composite = loadJson<CompositeMetricsDataset>("real/composite_metrics.json");

  it("renders plain-English 5-act OverviewView with interactive schedule toggles and conclusion", () => {
    const onNavigate = vi.fn();
    render(
      <OverviewView
        emf={emf}
        sec={sec}
        epa={epa}
        resinRates={resinRates}
        caaSchedules={caaSchedules}
        epaFate={epaFate}
        downstream={downstream}
        policy={policy}
        composite={composite}
        onNavigate={onNavigate}
      />
    );
    expect(
      screen.getByRole("heading", {
        name: "Why America Throws Away $7 Billion in Plastic Every Year",
      })
    ).toBeTruthy();
    expect(screen.getByText(/Act 1 · The 58-Year Split/i)).toBeTruthy();
    expect(screen.getByText(/Act 5 · What Actually Fixes the Incentives/i)).toBeTruthy();
    expect(screen.getByText("For Policymakers")).toBeTruthy();
    expect(screen.getByText("For the Supply Chain")).toBeTruthy();
    expect(screen.getByText("For Consumers")).toBeTruthy();
    expect(screen.getAllByTestId("mock-echart").length).toBe(6);

    expect(screen.getByRole("tab", { name: "CA 2027" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "CO 2027" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "OR 2027" })).toBeTruthy();
    expect(screen.getByRole("tab", { name: "OR Base" })).toBeTruthy();

    fireEvent.mouseDown(screen.getByRole("tab", { name: "CO 2027" }), { button: 0 });
    expect(screen.getByText(/Colorado 2027 dues hit/i)).toBeTruthy();
    fireEvent.mouseDown(screen.getByRole("tab", { name: "Total Tons" }), { button: 0 });
    fireEvent.click(screen.getByRole("button", { name: /Open TCO & BOM Calculator/i }));
    expect(onNavigate).toHaveBeenCalledWith("tco-bom", "swap");
  });

  it("renders CpgEprView with 7-state CAA schedules, CPI audit, and honest year tags", () => {
    const onNavigate = vi.fn();
    render(
      <CpgEprView
        emf={emf}
        sec={sec}
        resinRates={resinRates}
        caaSchedules={caaSchedules}
        composite={composite}
        onNavigate={onNavigate}
      />
    );
    expect(screen.getByRole("heading", { name: "CPG EPR Benchmark" })).toBeTruthy();
    expect(screen.getAllByText("The Coca-Cola Company").length).toBeGreaterThan(0);
    expect(screen.getByText(/Published US EPR State Fee Schedules/i)).toBeTruthy();
    expect(screen.getByText(/Inflation-Adjusted Plastic Intensity Audit/i)).toBeTruthy();
    expect(screen.getByText("(2022)")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Converters & Waste/i }));
    expect(onNavigate).toHaveBeenCalledWith("converters");
  });

  it("renders ConvertersView with both converter and waste operator tabs", () => {
    render(
      <ConvertersView
        sec={sec}
        wasteOperators={downstream.sec_waste_operators}
      />
    );
    expect(
      screen.getByRole("heading", { name: "Converters & Waste Operators" })
    ).toBeTruthy();
    expect(screen.getByText("Amcor plc")).toBeTruthy();
    expect(screen.getByRole("tab", { name: /Waste & Landfill Operators/i })).toBeTruthy();
  });

  it("renders FacilitiesView with both plants and landfills/WARM tabs", () => {
    render(
      <FacilitiesView
        epa={epa}
        ghgrpWaste={downstream.epa_ghgrp_waste}
        warmV16={downstream.epa_warm_v16}
      />
    );
    expect(screen.getByRole("heading", { name: "US Plants & Landfills" })).toBeTruthy();
    expect(screen.getByText("EPA GHGRP Facility Registry")).toBeTruthy();
    expect(
      screen.getByRole("tab", { name: /US Landfills & Lifecycle Carbon/i })
    ).toBeTruthy();
  });

  it("renders TcoBomView collapsed by default with live swap verdict and specs toggle", () => {
    const onNavigate = vi.fn();
    render(
      <TcoBomView
        eprConfig={eprConfig}
        activeTab="swap"
        onTabChange={() => {}}
        onNavigate={onNavigate}
      />
    );
    expect(screen.getByRole("heading", { name: "TCO & Custom BOM" })).toBeTruthy();
    expect(screen.getByText(/Verdict:/i)).toBeTruthy();
    expect(screen.queryByText("Incumbent Format")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Edit Specs" }));
    expect(screen.getByText("Incumbent Format")).toBeTruthy();
  });

  it("renders SourcesView with 13-table DuckDB warehouse and 11 public feeds", () => {
    render(<SourcesView catalog={catalog} resinRates={resinRates} />);
    expect(screen.getByRole("heading", { name: "Data & Sources" })).toBeTruthy();
    expect(screen.getByText("Audited vs. Modeled Boundary")).toBeTruthy();
    expect(screen.getByText(/13-table DuckDB warehouse/i)).toBeTruthy();
  });
});
