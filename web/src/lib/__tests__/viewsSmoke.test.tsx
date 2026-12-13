// @vitest-environment jsdom
import fs from "fs";
import path from "path";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type {
  EmfDataset,
  EpaDataset,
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
  const emf = loadJson<EmfDataset>("real/emf_cpg.json");
  const sec = loadJson<SecDataset>("real/sec_financials.json");
  const epa = loadJson<EpaDataset>("real/epa_facilities.json");
  const resinRates = loadJson<ResinEprRatesConfig>("real/resin_epr_rates.json");
  const catalog = loadJson<SourcesCatalog>("real/sources_catalog.json");
  const eprConfig = loadJson<EprConfig>("epr_config.json");

  it("renders OverviewView with consistent Volume Paradox thesis and chapter index", () => {
    const onNavigate = vi.fn();
    render(
      <OverviewView
        emf={emf}
        sec={sec}
        epa={epa}
        resinRates={resinRates}
        onNavigate={onNavigate}
      />
    );
    expect(screen.getByRole("heading", { name: "Overview" })).toBeTruthy();
    expect(screen.getAllByText(/Recycled content rose from/i).length).toBeGreaterThan(0);
    expect(screen.getByText("Key Findings Across the Packaging Chain")).toBeTruthy();
    fireEvent.click(screen.getAllByRole("button", { name: /CPG EPR Benchmark/i })[0]);
    expect(onNavigate).toHaveBeenCalledWith("cpg-epr");
  });

  it("renders CpgEprView with matched SEC CPGs, StoryNext link, and honest year tags", () => {
    const onNavigate = vi.fn();
    render(<CpgEprView emf={emf} sec={sec} resinRates={resinRates} onNavigate={onNavigate} />);
    expect(screen.getByRole("heading", { name: "CPG EPR Benchmark" })).toBeTruthy();
    expect(screen.getAllByText("The Coca-Cola Company").length).toBeGreaterThan(0);
    expect(screen.getByText("(2022)")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Packaging Converters/i }));
    expect(onNavigate).toHaveBeenCalledWith("converters");
  });

  it("renders ConvertersView with SEC 10-K peer financials", () => {
    render(<ConvertersView sec={sec} />);
    expect(screen.getByRole("heading", { name: "Packaging Converters" })).toBeTruthy();
    expect(screen.getByText("Amcor plc")).toBeTruthy();
  });

  it("renders FacilitiesView with EPA GHGRP fossil vs biogenic split", () => {
    render(<FacilitiesView epa={epa} />);
    expect(screen.getByRole("heading", { name: "US Facilities (EPA GHGRP)" })).toBeTruthy();
    expect(screen.getByText("EPA GHGRP Facility Registry")).toBeTruthy();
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

  it("renders SourcesView with methodology boundary and DuckDB schema explorer", () => {
    render(<SourcesView catalog={catalog} resinRates={resinRates} />);
    expect(screen.getByRole("heading", { name: "Data & Sources" })).toBeTruthy();
    expect(screen.getByText("Audited vs. Modeled Boundary")).toBeTruthy();
  });
});
