import { describe, expect, it } from "vitest";
import { runTimeSeriesForecast, type TimePoint } from "../forecasting";

function makeSyntheticSeries(): TimePoint[] {
  const out: TimePoint[] = [];
  for (let i = 0; i < 12; i++) {
    const month = String(i + 1).padStart(2, "0");
    out.push({
      date: `2023-${month}-01`,
      value: 100_000 + i * 2_500 + 8_000 * Math.sin((2 * Math.PI * i) / 12),
    });
  }
  return out;
}

describe("client-side deterministic forecasting", () => {
  const series = makeSyntheticSeries();

  it("generates forecast points and non-negative confidence bounds for all models", () => {
    for (const model of [
      "exponential_smoothing",
      "trend_seasonality",
      "moving_average",
    ] as const) {
      const res = runTimeSeriesForecast(series, 6, model);
      expect(res.points.length).toBe(18);
      const future = res.points.slice(12);
      expect(future.every((p) => (p.forecast ?? -1) >= 0)).toBe(true);
      expect(future.every((p) => (p.lower ?? -1) >= 0 && (p.upper ?? 0) >= (p.forecast ?? 0))).toBe(
        true
      );
      expect(res.rmse).toBeGreaterThanOrEqual(0);
      expect(res.mape).toBeGreaterThanOrEqual(0);
    }
  });
});
