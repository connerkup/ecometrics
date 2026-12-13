import { ArrowRight } from "lucide-react";
import type { ViewId } from "@/components/layout/AppShell";

interface StoryNextProps {
  prompt: string;
  targetLabel: string;
  targetView: ViewId;
  onNavigate: (view: ViewId) => void;
}

export function StoryNext({ prompt, targetLabel, targetView, onNavigate }: StoryNextProps) {
  return (
    <div className="border-t border-slate-200 pt-4 mt-2 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2 text-xs">
      <span className="text-slate-500">{prompt}</span>
      <button
        type="button"
        onClick={() => onNavigate(targetView)}
        className="font-medium text-teal-700 hover:text-teal-900 inline-flex items-center gap-1 cursor-pointer self-start sm:self-auto transition-colors"
      >
        <span>{targetLabel}</span>
        <ArrowRight className="h-3.5 w-3.5" />
      </button>
    </div>
  );
}
