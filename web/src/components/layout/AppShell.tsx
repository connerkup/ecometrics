import { useState, type ReactNode } from "react";
import {
  BarChart3,
  Database,
  DollarSign,
  ExternalLink,
  LayoutDashboard,
  Leaf,
  Menu,
  Scale,
  TrendingUp,
  Truck,
  Users,
  X,
} from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

export type ViewId =
  | "home"
  | "epr"
  | "overview"
  | "esg"
  | "finance"
  | "supply-chain"
  | "customers"
  | "forecasting"
  | "data-browser";

export interface NavItem {
  id: ViewId;
  label: string;
  section: "Flagship" | "Warehouse Analytics" | "Platform";
  icon: typeof Scale;
}

export const NAV_ITEMS: NavItem[] = [
  { id: "home", label: "Command Center", section: "Flagship", icon: LayoutDashboard },
  { id: "epr", label: "EPR & Landed-TCO", section: "Flagship", icon: Scale },
  { id: "overview", label: "Executive Overview", section: "Warehouse Analytics", icon: BarChart3 },
  { id: "esg", label: "ESG & Material Flow", section: "Warehouse Analytics", icon: Leaf },
  { id: "finance", label: "Financial Performance", section: "Warehouse Analytics", icon: DollarSign },
  { id: "supply-chain", label: "Supply Chain & Quality", section: "Warehouse Analytics", icon: Truck },
  { id: "customers", label: "Customer Segments", section: "Warehouse Analytics", icon: Users },
  { id: "forecasting", label: "Time-Series Forecast", section: "Platform", icon: TrendingUp },
  { id: "data-browser", label: "dbt / DuckDB Catalog", section: "Platform", icon: Database },
];

interface AppShellProps {
  activeView: ViewId;
  onSelectView: (view: ViewId) => void;
  children: ReactNode;
}

export function AppShell({ activeView, onSelectView, children }: AppShellProps) {
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  const sections: NavItem["section"][] = ["Flagship", "Warehouse Analytics", "Platform"];

  const renderNav = () => (
    <nav aria-label="Primary navigation" className="flex flex-col gap-5 px-3 py-4">
      {sections.map((section) => (
        <div key={section}>
          <div className="px-2.5 pb-1.5 text-[10px] font-semibold uppercase tracking-wider text-slate-400">
            {section}
          </div>
          <ul className="flex flex-col gap-0.5">
            {NAV_ITEMS.filter((i) => i.section === section).map((item) => {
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
                      "flex w-full items-center gap-2.5 rounded-md px-2.5 py-2 text-xs font-medium transition-colors cursor-pointer",
                      isActive
                        ? "bg-slate-900 text-white"
                        : "text-slate-700 hover:bg-slate-100 hover:text-slate-900"
                    )}
                  >
                    <Icon className="h-3.5 w-3.5 shrink-0" />
                    <span>{item.label}</span>
                  </button>
                </li>
              );
            })}
          </ul>
        </div>
      ))}
    </nav>
  );

  return (
    <div className="min-h-screen bg-[#F8F9FA] text-slate-900 flex flex-col lg:flex-row">
      {/* Desktop Sidebar */}
      <aside className="hidden lg:flex lg:w-60 lg:flex-col lg:shrink-0 lg:sticky lg:top-0 lg:h-screen border-r border-slate-200 bg-white">
        <div className="flex h-14 items-center justify-between border-b border-slate-200 px-4">
          <div className="flex items-center gap-2">
            <span className="inline-flex h-6 w-6 items-center justify-center rounded bg-teal-700 text-[11px] font-bold text-white">
              EM
            </span>
            <span className="text-sm font-semibold tracking-tight text-slate-900">EcoMetrics</span>
          </div>
          <span className="text-[10px] font-mono-tabular text-slate-500">dbt + DuckDB</span>
        </div>
        <div className="flex-1 overflow-y-auto">{renderNav()}</div>
        <div className="border-t border-slate-200 p-4 text-[11px] text-slate-500 space-y-2">
          <p>Static client build exported directly from dbt marts.</p>
          <a
            href="https://github.com/connerkup/ecometrics"
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1 font-medium text-slate-800 hover:underline"
          >
            GitHub Repository
            <ExternalLink className="h-3 w-3" />
          </a>
        </div>
      </aside>

      {/* Mobile Header + Drawer */}
      <header className="sticky top-0 z-30 flex h-14 items-center justify-between border-b border-slate-200 bg-white px-4 lg:px-6 lg:hidden">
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
          <span className="text-sm font-semibold text-slate-900">EcoMetrics</span>
        </div>
        <Badge variant="forest">Client-Side · Zero Cold Start</Badge>
      </header>

      {mobileNavOpen && (
        <div className="fixed inset-0 top-14 z-20 bg-white border-b border-slate-200 overflow-y-auto lg:hidden">
          {renderNav()}
        </div>
      )}

      {/* Main Content */}
      <div className="flex-1 flex flex-col min-w-0">
        <div className="hidden lg:flex h-14 items-center justify-between border-b border-slate-200 bg-white px-6">
          <div className="flex items-center gap-2">
            <Badge variant="neutral">Synthetic Multi-Plant dbt Dataset (PackagingCo)</Badge>
            <Badge variant="forest">Public US EPR Fee Benchmarks (OR / CO / CA SB 54)</Badge>
          </div>
          <div className="flex items-center gap-4 text-xs text-slate-500">
            <span>100% Client-Side Computation</span>
            <a
              href="https://github.com/connerkup/ecometrics"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1 font-medium text-slate-700 hover:text-slate-900"
            >
              Source
              <ExternalLink className="h-3 w-3" />
            </a>
          </div>
        </div>

        <main className="flex-1 p-4 sm:p-6 max-w-[1400px] w-full mx-auto">{children}</main>
      </div>
    </div>
  );
}
