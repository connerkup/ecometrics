import { useState, type ReactNode } from "react";
import {
  BarChart3,
  Building2,
  Database,
  ExternalLink,
  Factory,
  Menu,
  Scale,
  SlidersHorizontal,
  X,
} from "lucide-react";
import { cn } from "@/lib/utils";

export type ViewId =
  | "overview"
  | "cpg-epr"
  | "converters"
  | "facilities"
  | "tco-bom"
  | "sources";

export interface NavItem {
  id: ViewId;
  label: string;
  group: "story" | "verify" | "tools";
  icon: typeof Scale;
}

export const NAV_ITEMS: NavItem[] = [
  { id: "overview", label: "Overview", group: "story", icon: BarChart3 },
  { id: "cpg-epr", label: "Brand EPR", group: "verify", icon: Scale },
  { id: "converters", label: "Converters & Waste", group: "verify", icon: Building2 },
  { id: "facilities", label: "Plants & Landfills", group: "verify", icon: Factory },
  { id: "tco-bom", label: "TCO & Custom BOM", group: "tools", icon: SlidersHorizontal },
  { id: "sources", label: "Data & Sources", group: "tools", icon: Database },
];

interface AppShellProps {
  activeView: ViewId;
  onSelectView: (view: ViewId) => void;
  children: ReactNode;
}

export function AppShell({ activeView, onSelectView, children }: AppShellProps) {
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  const storyItems = NAV_ITEMS.filter((i) => i.group === "story");
  const verifyItems = NAV_ITEMS.filter((i) => i.group === "verify");
  const toolItems = NAV_ITEMS.filter((i) => i.group === "tools");

  const renderItemList = (items: NavItem[]) => (
    <ul className="flex flex-col gap-0.5">
      {items.map((item) => {
        const Icon = item.icon;
        const isActive = activeView === item.id;
        return (
          <li key={item.id}>
            <button
              type="button"
              onClick={() => {
                onSelectView(item.id);
                setMobileNavOpen(false);
              }}
              aria-current={isActive ? "page" : undefined}
              className={cn(
                "flex w-full items-center gap-2.5 rounded-md px-2.5 py-2 text-xs transition-colors cursor-pointer",
                isActive
                  ? "bg-white text-slate-900 font-medium shadow-2xs ring-1 ring-slate-200/90"
                  : "text-slate-600 font-normal hover:bg-slate-100/80 hover:text-slate-900"
              )}
            >
              <Icon className="h-3.5 w-3.5 shrink-0 text-slate-500" />
              <span>{item.label}</span>
            </button>
          </li>
        );
      })}
    </ul>
  );

  const renderNav = () => (
    <nav aria-label="Primary navigation" className="px-3 py-4 space-y-4">
      <div>
        <div className="px-2.5 pb-1 text-[10px] font-medium uppercase tracking-wider text-slate-400">
          The Story
        </div>
        {renderItemList(storyItems)}
      </div>
      <div className="border-t border-slate-200/80 pt-3">
        <div className="px-2.5 pb-1 text-[10px] font-medium uppercase tracking-wider text-slate-400">
          Verify the Data
        </div>
        {renderItemList(verifyItems)}
      </div>
      <div className="border-t border-slate-200/80 pt-3">
        <div className="px-2.5 pb-1 text-[10px] font-medium uppercase tracking-wider text-slate-400">
          Tools &amp; Audit
        </div>
        {renderItemList(toolItems)}
      </div>
    </nav>
  );

  return (
    <div className="min-h-screen bg-[var(--bg)] text-slate-900 flex flex-col lg:flex-row">
      {/* Desktop Sidebar */}
      <aside className="hidden lg:flex lg:w-52 lg:flex-col lg:shrink-0 lg:sticky lg:top-0 lg:h-screen border-r border-slate-200 bg-slate-50/70">
        <div className="h-13 px-4 flex items-center border-b border-slate-200/80">
          <span className="text-sm font-semibold tracking-tight text-slate-900">EcoMetrics</span>
        </div>
        <div className="flex-1 overflow-y-auto">{renderNav()}</div>
        <div className="border-t border-slate-200 px-4 py-3 flex items-center justify-between text-[11px] text-slate-500">
          <span>SEC · EPA · BLS · EMF</span>
          <a
            href="https://github.com/connerkup/ecometrics"
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1 hover:text-slate-900"
          >
            GitHub
            <ExternalLink className="h-3 w-3" />
          </a>
        </div>
      </aside>

      {/* Mobile Header + Drawer */}
      <header className="sticky top-0 z-30 flex h-13 items-center justify-between border-b border-slate-200 bg-white px-4 lg:hidden">
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => setMobileNavOpen((prev) => !prev)}
            aria-label={mobileNavOpen ? "Close navigation menu" : "Open navigation menu"}
            aria-expanded={mobileNavOpen}
            className="rounded-md p-1.5 text-slate-700 hover:bg-slate-100"
          >
            {mobileNavOpen ? <X className="h-5 w-5" /> : <Menu className="h-5 w-5" />}
          </button>
          <span className="text-sm font-semibold tracking-tight text-slate-900">EcoMetrics</span>
        </div>
      </header>

      {mobileNavOpen && (
        <div className="fixed inset-0 top-13 z-20 bg-slate-50 border-b border-slate-200 overflow-y-auto lg:hidden">
          {renderNav()}
        </div>
      )}

      {/* Main Content */}
      <div className="flex-1 flex flex-col min-w-0">
        <main className="flex-1 px-4 py-5 sm:px-8 sm:py-6 max-w-[1280px] w-full mx-auto">
          {children}
        </main>
      </div>
    </div>
  );
}
