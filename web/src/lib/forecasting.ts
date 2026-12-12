export interface TimePoint {
  date: string;
  value: number;
}

export interface ForecastPoint {
  date: string;
  actual: number | null;
  forecast: number | null;
  lower: number | null;
  upper: number | null;
}

export interface ForecastResult {
  points: ForecastPoint[];
  rmse: number;
  mape: number;
  projectedTotal: number;
  growthPct: number;
}

function addMonthsIso(isoDate: string, offsetMonths: number): string {
  const [yStr, mStr] = isoDate.split("-");
  const year = Number(yStr);
  const monthIdx = Number(mStr) - 1 + offsetMonths;
  const targetYear = year + Math.floor(monthIdx / 12);
  const targetMonth = ((monthIdx % 12) + 12) % 12;
  const mm = String(targetMonth + 1).padStart(2, "0");
  return `${targetYear}-${mm}-01`;
}

function computeResidualStd(actual: number[], fitted: number[]): { std: number; rmse: number; mape: number } {
  if (actual.length === 0) return { std: 0, rmse: 0, mape: 0 };
  let sqErr = 0;
  let apeSum = 0;
  let apeCount = 0;
  for (let i = 0; i < actual.length; i++) {
    const err = actual[i] - fitted[i];
    sqErr += err * err;
    if (Math.abs(actual[i]) > 1e-6) {
      apeSum += Math.abs(err) / Math.abs(actual[i]);
      apeCount += 1;
    }
  }
  const mse = sqErr / actual.length;
  const rmse = Math.sqrt(mse);
  const mape = apeCount > 0 ? (apeSum / apeCount) * 100 : 0;
  return { std: rmse, rmse, mape };
}

function solveLinearSystem(matrix: number[][], rhs: number[]): number[] {
  const n = rhs.length;
  const A = matrix.map((row, idx) => [...row, rhs[idx]]);

  for (let i = 0; i < n; i++) {
    let maxRow = i;
    for (let k = i + 1; k < n; k++) {
      if (Math.abs(A[k][i]) > Math.abs(A[maxRow][i])) maxRow = k;
    }
    [A[i], A[maxRow]] = [A[maxRow], A[i]];

    const pivot = A[i][i];
    if (Math.abs(pivot) < 1e-10) {
      return new Array(n).fill(0);
    }
    for (let j = i; j <= n; j++) A[i][j] /= pivot;
    for (let k = 0; k < n; k++) {
      if (k !== i) {
        const factor = A[k][i];
        for (let j = i; j <= n; j++) A[k][j] -= factor * A[i][j];
      }
    }
  }
  return A.map((row) => row[n]);
}

export type ForecastModelType = "exponential_smoothing" | "trend_seasonality" | "moving_average";

export function runTimeSeriesForecast(
  series: TimePoint[],
  horizonMonths: number,
  model: ForecastModelType
): ForecastResult {
  const sorted = [...series].sort((a, b) => a.date.localeCompare(b.date));
  if (sorted.length === 0) {
    return { points: [], rmse: 0, mape: 0, projectedTotal: 0, growthPct: 0 };
  }

  const values = sorted.map((p) => p.value);
  const n = values.length;
  const lastDate = sorted[n - 1].date;
  let fitted: number[] = new Array(n).fill(values[0]);
  const futureValues: number[] = [];

  if (model === "moving_average") {
    const win = Math.min(3, n);
    fitted = values.map((_, idx) => {
      const start = Math.max(0, idx - win + 1);
      const slice = values.slice(start, idx + 1);
      return slice.reduce((a, b) => a + b, 0) / slice.length;
    });
    const lastMean =
      values.slice(Math.max(0, n - win)).reduce((a, b) => a + b, 0) / win;
    for (let h = 1; h <= horizonMonths; h++) {
      futureValues.push(Math.max(0, lastMean));
    }
  } else if (model === "exponential_smoothing") {
    const alpha = 0.45;
    const beta = 0.2;
    let level = values[0];
    let trend = n > 1 ? values[1] - values[0] : 0;
    fitted = [values[0]];
    for (let t = 1; t < n; t++) {
      const forecastT = level + trend;
      fitted.push(Math.max(0, forecastT));
      const prevLevel = level;
      level = alpha * values[t] + (1 - alpha) * (level + trend);
      trend = beta * (level - prevLevel) + (1 - beta) * trend;
    }
    for (let h = 1; h <= horizonMonths; h++) {
      futureValues.push(Math.max(0, level + h * trend));
    }
  } else {
    // Trend + harmonic seasonality (12-month cycle) via OLS normal equations
    const X = values.map((_, t) => {
      const angle = (2 * Math.PI * (t % 12)) / 12;
      return [1, t, Math.sin(angle), Math.cos(angle)];
    });
    const p = 4;
    const XtX = Array.from({ length: p }, () => new Array(p).fill(0));
    const XtY = new Array(p).fill(0);
    for (let i = 0; i < n; i++) {
      for (let j = 0; j < p; j++) {
        XtY[j] += X[i][j] * values[i];
        for (let k = 0; k < p; k++) {
          XtX[j][k] += X[i][j] * X[i][k];
        }
      }
    }
    const coef = solveLinearSystem(XtX, XtY);
    fitted = X.map((row) =>
      Math.max(0, row.reduce((sum, xj, idx) => sum + xj * coef[idx], 0))
    );
    for (let h = 1; h <= horizonMonths; h++) {
      const t = n - 1 + h;
      const angle = (2 * Math.PI * (t % 12)) / 12;
      const features = [1, t, Math.sin(angle), Math.cos(angle)];
      const pred = features.reduce((sum, xj, idx) => sum + xj * coef[idx], 0);
      futureValues.push(Math.max(0, pred));
    }
  }

  const evalSlice = n > 3 ? 1 : 0;
  const { std, rmse, mape } = computeResidualStd(
    values.slice(evalSlice),
    fitted.slice(evalSlice)
  );

  const points: ForecastPoint[] = sorted.map((p, idx) => ({
    date: p.date,
    actual: p.value,
    forecast: idx === n - 1 ? p.value : null,
    lower: idx === n - 1 ? p.value : null,
    upper: idx === n - 1 ? p.value : null,
  }));

  for (let h = 1; h <= horizonMonths; h++) {
    const val = futureValues[h - 1];
    const band = 1.645 * std * Math.sqrt(h);
    points.push({
      date: addMonthsIso(lastDate, h),
      actual: null,
      forecast: val,
      lower: Math.max(0, val - band),
      upper: val + band,
    });
  }

  const projectedTotal = futureValues.reduce((a, b) => a + b, 0);
  const recentWindow = values.slice(Math.max(0, n - Math.min(n, horizonMonths)));
  const recentAvg =
    recentWindow.reduce((a, b) => a + b, 0) / Math.max(1, recentWindow.length);
  const futureAvg = projectedTotal / Math.max(1, futureValues.length);
  const growthPct = recentAvg > 0 ? ((futureAvg - recentAvg) / recentAvg) * 100 : 0;

  return {
    points,
    rmse,
    mape,
    projectedTotal,
    growthPct,
  };
}
