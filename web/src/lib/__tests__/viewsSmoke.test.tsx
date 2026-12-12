// @vitest-environment jsdom
import fs from "fs";
import path from "path";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { EprConfig, EsgRow, FinanceRow, SupplyChainRow } from "@/lib/types";
import { OverviewView } from "@/views/OverviewView";
import { SwapTcoTab } from "@/views/epr/SwapTcoTab";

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

function loadJson<T>(filename: string): T {
  return JSON.parse(fs.readFileSync(path.join(dataDir, filename), "utf-8")) as T;
}

describe("Core views smoke render", () => {
  const finance = loadJson<FinanceRow[]>("finance.json");
  const esg = loadJson<EsgRow[]>("esg.json");
  const supplyChain = loadJson<SupplyChainRow[]>("supply_chain.json");
  const eprConfig = loadJson<EprConfig>("epr_config.json");

  it("renders unified OverviewView with MetricStrip, charts, and product summary table", () => {
    render(
      <OverviewView
        finance={finance}
        esg={esg}
        supplyChain={supplyChain}
        eprConfig={eprConfig}
        onNavigate={() => {}}
      />
    );

    expect(screen.getByRole("heading", { name: "Overview" })).toBeTruthy();
    expect(screen.getByText("Statutory EPR Exposure")).toBeTruthy();
    expect(screen.getByText("Product Line Summary")).toBeTruthy();
  });

  it("renders SwapTcoTab collapsed by default and toggles progressive specs panel", () => {
    render(<SwapTcoTab eprConfig={eprConfig} />);

    expect(screen.queryByText("Incumbent Format")).toBeNull();
    expect(screen.getByText("Landed TCO Cost Stack ($ per 1,000 Units)")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Edit Specs" }));
    expect(screen.getByText("Incumbent Format")).toBeTruthy();
    expect(screen.getByText("Alternative Format")).toBeTruthy();
    expect(screen.getByText("Lane & Demand")).toBeTruthy();
  });
});
