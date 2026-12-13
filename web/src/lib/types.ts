export interface FinanceRow {
  date: string;
  year: number;
  month: number;
  quarter: number;
  product_line: string;
  region: string;
  customer_segment: string;
  customer_tier: string;
  market_type: string;
  total_units_sold: number;
  total_revenue: number;
  total_cost_of_goods: number;
  total_operating_cost: number;
  total_profit_margin: number;
  total_weight_kg: number;
  total_volume_liters: number;
  total_transactions: number;
  overall_profit_margin_pct: number;
  sustainable_product_rate_pct: number;
}

export interface EsgRow {
  date: string;
  year: number;
  month: number;
  quarter: number;
  product_line: string;
  facility: string;
  facility_region: string;
  total_batch_size: number;
  total_emissions_kg_co2: number;
  total_energy_consumption_kwh: number;
  total_water_usage_liters: number;
  total_water_recycled_liters: number;
  total_waste_generated_kg: number;
  avg_recycled_material_pct: number;
  avg_virgin_material_pct: number;
  avg_recycling_rate_pct: number;
  avg_renewable_energy_pct: number;
  avg_efficiency_rating: number;
  avg_quality_score: number;
  avg_defect_rate_pct: number;
  overall_water_recycling_pct: number;
  sustainability_score: number;
}

export interface SupplyChainRow {
  date: string;
  month_start: string;
  supplier: string;
  order_id: string;
  order_quantity: number;
  order_value: number;
  unit_cost: number;
  on_time_delivery: boolean;
  delivery_variance_days: number;
  actual_delivery_days: number;
  expected_delivery_days: number;
  quality_issues: boolean;
  defect_quantity: number;
  defect_rate_pct: number;
  supplier_reliability: number;
  sustainability_rating: number;
  delivery_performance: string;
  quality_status: string;
  sustainability_category: string;
}

export interface EprJurisdictionSchedule {
  key: string;
  label: string;
  source_note: string;
  effective_year: number;
  base_rates_per_lb: Record<string, number>;
  pcr_bonus_max: number;
  low_recyclability_malus: number;
  fixed_plastic_surcharge_per_lb?: number;
  component_fee_usd_per_unit?: number;
}

export interface PackagingFormatSpec {
  name: string;
  material_category: string;
  unit_bom_usd: number;
  unit_weight_kg: number;
  units_per_pallet: number;
  pallets_per_truckload: number;
  recycled_content_pct: number;
  recycling_rate_pct: number;
  co2e_kg_per_unit: number;
  storage_months: number;
  monthly_pallet_storage_usd: number;
}

export interface EprConfig {
  kg_to_lb: number;
  schedules: Record<string, EprJurisdictionSchedule>;
  archetypes: Record<string, PackagingFormatSpec>;
}

export interface CatalogColumnMeta {
  name: string;
  type: string;
  null_count: number;
  null_pct: number;
}

export interface CatalogTable {
  name: string;
  row_count: number;
  column_count: number;
  columns: CatalogColumnMeta[];
  sample_rows: Record<string, unknown>[];
}

export interface CatalogData {
  database: string;
  table_count: number;
  tables: CatalogTable[];
}

export interface PortfolioExposureRow {
  product_line: string;
  total_weight_kg: number;
  total_revenue: number;
  total_profit_margin: number;
  avg_recycled_material_pct: number;
  avg_recycling_rate_pct: number;
  total_emissions_kg_co2: number;
  total_weight_lb: number;
  covered_weight_lb: number;
  base_rate_per_lb: number;
  eco_mod_factor: number;
  effective_rate_per_lb: number;
  gross_epr_fee_usd: number;
  net_epr_fee_usd: number;
  eco_mod_savings_usd: number;
  post_epr_profit_usd: number;
  pre_epr_margin_pct: number;
  post_epr_margin_pct: number;
  epr_pct_of_revenue: number;
  margin_compression_bps: number;
}

export interface FormatTcoBreakdown {
  bom_per_1k: number;
  freight_per_1k: number;
  warehouse_per_1k: number;
  epr_per_1k: number;
  carbon_per_1k: number;
  landed_tco_per_1k: number;
  units_per_truck: number;
  effective_epr_rate_per_lb: number;
  co2e_kg_per_1k: number;
}

export interface BreakevenResult {
  breakeven_miles: number | null;
  status: "cheaper_at_origin" | "breakeven_exists" | "no_freight_breakeven" | "equivalent";
  non_freight_delta_per_1k: number;
  freight_savings_per_mile_per_1k: number;
}

export interface SwapComparisonResult {
  incumbent: FormatTcoBreakdown;
  alternative: FormatTcoBreakdown;
  net_savings_per_1k: number;
  annual_ebitda_impact_usd: number;
  co2e_reduction_kg_per_1k: number;
  annual_co2e_reduction_kg: number;
  co2e_reduction_pct: number;
  breakeven: BreakevenResult;
}

export interface MigrationSummaryRow {
  Metric: string;
  Baseline: number;
  "Post-Migration": number;
  Delta: number;
}

export interface MigrationSimulationResult {
  summary_table: MigrationSummaryRow[];
  metrics: {
    baseline_revenue_usd: number;
    baseline_epr_fee_usd: number;
    post_migration_epr_fee_usd: number;
    epr_fee_delta_usd: number;
    cogs_delta_usd: number;
    opex_delta_usd: number;
    baseline_post_epr_profit_usd: number;
    post_migration_profit_usd: number;
    net_ebitda_delta_usd: number;
    baseline_post_epr_margin_pct: number;
    post_migration_margin_pct: number;
    baseline_emissions_kg_co2: number;
    post_migration_emissions_kg_co2: number;
    emissions_delta_kg_co2: number;
  };
}

export interface CustomBomRow {
  sku: string;
  description: string;
  product_line: string;
  annual_units: number;
  unit_weight_kg: number;
  recycled_content_pct: number;
  recycling_rate_pct: number;
}
