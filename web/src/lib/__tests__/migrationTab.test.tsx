// @vitest-environment jsdom
import fs from "fs";
import path from "path";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { EprConfig, EsgRow, FinanceRow } from "@/lib/types";
import { MigrationTab } from "@/views/epr/MigrationTab";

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

describe("MigrationTab", () => {
  it("renders KPI summary cards, bridge chart, and summary table without throwing", () => {
    const finance = loadJson<FinanceRow[]>("finance.json");
    const esg = loadJson<EsgRow[]>("esg.json");
    const eprConfig = loadJson<EprConfig>("epr_config.json");

    render(<MigrationTab finance={finance} esg={esg} eprConfig={eprConfig} />);

    expect(screen.getByText("Post-EPR Portfolio Margin")).toBeTruthy();
    expect(screen.getByText("Portfolio Before vs After Summary")).toBeTruthy();
    expect(screen.getByTestId("mock-echart").textContent).toContain("waterfall");
  });
});
