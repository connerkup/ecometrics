import { Card } from "./card";
import { cn } from "@/lib/utils";

interface KpiCardProps {
  label: string;
  value: string;
  delta?: string;
  tone?: "neutral" | "positive" | "negative" | "amber";
}

const toneClasses: Record<NonNullable<KpiCardProps["tone"]>, string> = {
  neutral: "text-slate-500",
  positive: "text-teal-700",
  negative: "text-red-700",
  amber: "text-amber-700",
};

export function KpiCard({ label, value, delta, tone = "neutral" }: KpiCardProps) {
  return (
    <Card className="p-4">
      <div className="text-[11px] font-medium uppercase tracking-wide text-slate-500">
        {label}
      </div>
      <div className="mt-1.5 text-xl font-semibold text-slate-900 font-mono-tabular">
        {value}
      </div>
      {delta && (
        <div className={cn("mt-1 text-xs font-medium font-mono-tabular", toneClasses[tone])}>
          {delta}
        </div>
      )}
    </Card>
  );
}
