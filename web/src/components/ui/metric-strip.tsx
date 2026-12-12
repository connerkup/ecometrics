import { cn } from "@/lib/utils";

export interface MetricItem {
  label: string;
  value: string;
  detail?: string;
  tone?: "neutral" | "positive" | "negative" | "amber";
}

interface MetricStripProps {
  items: MetricItem[];
  className?: string;
}

const detailTones: Record<NonNullable<MetricItem["tone"]>, string> = {
  neutral: "text-slate-500",
  positive: "text-teal-700",
  negative: "text-red-700",
  amber: "text-amber-700",
};

export function MetricStrip({ items, className }: MetricStripProps) {
  const colsClass =
    items.length === 3
      ? "grid-cols-1 sm:grid-cols-3"
      : "grid-cols-1 sm:grid-cols-2 lg:grid-cols-4";

  return (
    <div
      className={cn(
        "grid border-y border-slate-200 divide-y sm:divide-y-0 sm:divide-x divide-slate-200",
        colsClass,
        className
      )}
    >
      {items.map((item) => (
        <div key={item.label} className="py-3.5 sm:px-5 first:sm:pl-0 last:sm:pr-0">
          <div className="text-xs text-slate-500">{item.label}</div>
          <div className="mt-1 text-2xl font-semibold tracking-tight text-slate-900 font-mono-tabular">
            {item.value}
          </div>
          {item.detail && (
            <div className={cn("mt-1 text-xs", detailTones[item.tone ?? "neutral"])}>
              {item.detail}
            </div>
          )}
        </div>
      ))}
    </div>
  );
}
