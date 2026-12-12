import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { EprConfig, EsgRow, FinanceRow } from "@/lib/types";
import { CustomBomTab } from "./epr/CustomBomTab";
import { EprExposureTab } from "./epr/EprExposureTab";
import { MigrationTab } from "./epr/MigrationTab";
import { SwapTcoTab } from "./epr/SwapTcoTab";

export type EprTabId = "exposure" | "swap" | "migration" | "custom-bom";

interface EprTcoViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  eprConfig: EprConfig;
  activeTab: EprTabId;
  onTabChange: (tab: EprTabId) => void;
}

export function EprTcoView({
  finance,
  esg,
  eprConfig,
  activeTab,
  onTabChange,
}: EprTcoViewProps) {
  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">
          EPR &amp; Landed-TCO
        </h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Statutory fee exposure, packaging swap TCO, migration bridge, and browser-local BOM calculator.
        </p>
      </div>

      <Tabs value={activeTab} onValueChange={(v) => onTabChange(v as EprTabId)}>
        <TabsList>
          <TabsTrigger value="exposure">Portfolio Exposure</TabsTrigger>
          <TabsTrigger value="swap">Material Swap &amp; TCO</TabsTrigger>
          <TabsTrigger value="migration">Migration Bridge</TabsTrigger>
          <TabsTrigger value="custom-bom">Custom BOM</TabsTrigger>
        </TabsList>

        <TabsContent value="exposure">
          <EprExposureTab finance={finance} esg={esg} eprConfig={eprConfig} />
        </TabsContent>
        <TabsContent value="swap">
          <SwapTcoTab eprConfig={eprConfig} />
        </TabsContent>
        <TabsContent value="migration">
          <MigrationTab finance={finance} esg={esg} eprConfig={eprConfig} />
        </TabsContent>
        <TabsContent value="custom-bom">
          <CustomBomTab eprConfig={eprConfig} />
        </TabsContent>
      </Tabs>
    </div>
  );
}
