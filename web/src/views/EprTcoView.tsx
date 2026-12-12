import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { EprConfig, EsgRow, FinanceRow } from "@/lib/types";
import { CustomBomTab } from "./epr/CustomBomTab";
import { EprExposureTab } from "./epr/EprExposureTab";
import { MigrationTab } from "./epr/MigrationTab";
import { SwapTcoTab } from "./epr/SwapTcoTab";

interface EprTcoViewProps {
  finance: FinanceRow[];
  esg: EsgRow[];
  eprConfig: EprConfig;
}

export function EprTcoView({ finance, esg, eprConfig }: EprTcoViewProps) {
  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight text-slate-900">
          Statutory US EPR & Landed-TCO Simulator
        </h1>
        <p className="mt-1 text-xs text-slate-600">
          Model state EPR fee liabilities, compare packaging swap unit economics across freight distances, and run browser-local BOM evaluations.
        </p>
      </div>

      <Tabs defaultValue="exposure">
        <TabsList>
          <TabsTrigger value="exposure">1. Portfolio EPR Exposure</TabsTrigger>
          <TabsTrigger value="swap">2. Material Swap & Freight Radius</TabsTrigger>
          <TabsTrigger value="migration">3. Portfolio Migration & Bridge</TabsTrigger>
          <TabsTrigger value="custom-bom">4. Upload Your Own BOM (Local)</TabsTrigger>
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
