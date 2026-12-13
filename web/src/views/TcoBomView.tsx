import type { ViewId } from "@/components/layout/AppShell";
import { StoryNext } from "@/components/ui/story-next";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { EprConfig } from "@/lib/types";
import { CustomBomTab } from "./epr/CustomBomTab";
import { SwapTcoTab } from "./epr/SwapTcoTab";

export type TcoTabId = "swap" | "custom-bom";

interface TcoBomViewProps {
  eprConfig: EprConfig;
  activeTab: TcoTabId;
  onTabChange: (tab: TcoTabId) => void;
  onNavigate?: (view: ViewId) => void;
}

export function TcoBomView({ eprConfig, activeTab, onTabChange, onNavigate }: TcoBomViewProps) {
  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-slate-900">TCO &amp; Custom BOM</h1>
        <p className="mt-0.5 text-xs text-slate-500">
          Switching packaging is rarely just BOM price vs. EPR: freight cube density and haul distance frequently dominate landed cost.
        </p>
      </div>

      <Tabs value={activeTab} onValueChange={(v) => onTabChange(v as TcoTabId)}>
        <TabsList>
          <TabsTrigger value="swap">Material Swap &amp; TCO</TabsTrigger>
          <TabsTrigger value="custom-bom">Custom BOM</TabsTrigger>
        </TabsList>

        <TabsContent value="swap">
          <SwapTcoTab eprConfig={eprConfig} />
        </TabsContent>
        <TabsContent value="custom-bom">
          <CustomBomTab eprConfig={eprConfig} />
        </TabsContent>
      </Tabs>

      {onNavigate && (
        <StoryNext
          prompt="Next: Inspect exact SEC, EMF, and EPA sources and audited vs. modeled boundaries."
          targetLabel="Data & Sources"
          targetView="sources"
          onNavigate={onNavigate}
        />
      )}
    </div>
  );
}
