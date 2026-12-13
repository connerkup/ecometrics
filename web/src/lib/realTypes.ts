export interface EmfHistoryPoint {
  year: number;
  weight_mt: number | null;
  pcr_pct: number | null;
  d4r_pct: number | null;
  recyclable_pct: number | null;
}

export interface EmfResinMix {
  pet_bottles_pct: number;
  pet_thermoforms_other_pct: number;
  rigid_hdpe_pp_pct: number;
  flexible_film_pct: number;
  ps_eps_pvc_other_pct: number;
  compostable_pct: number;
}

export interface EmfCompanyRow {
  company_name: string;
  category: string;
  sector: string;
  hq: string;
  revenue_band: string;
  website: string;
  gc2030_signatory: boolean;
  assurance_status: string;
  scope_pct: number | null;
  disclosing_weight: boolean;
  ticker: string | null;
  sec_cik: string | null;
  sec_cohort: "cpg" | "converter" | null;
  latest_year: number;
  latest_weight_mt: number;
  latest_pcr_pct: number;
  latest_d4r_pct: number | null;
  latest_recyclable_pct: number | null;
  baseline_year: number | null;
  baseline_weight_mt: number | null;
  virgin_reduction_target_pct: number | null;
  pcr_target_pct: number | null;
  reuse_share_pct: number | null;
  portfolio_disclosed: boolean;
  resin_mix: EmfResinMix | null;
  history: EmfHistoryPoint[];
}

export interface EmfDataset {
  source_name: string;
  source_url: string;
  file_url: string;
  company_count: number;
  companies: EmfCompanyRow[];
}

export interface SecAnnualRow {
  fiscal_year: number;
  period_end: string;
  form: string;
  filed: string;
  revenue_usd: number | null;
  cogs_usd: number | null;
  operating_income_usd: number | null;
  operating_income_source: "reported" | "ebit_derived" | "missing";
  net_income_usd: number | null;
  gross_margin_pct: number | null;
  operating_margin_pct: number | null;
  net_margin_pct: number | null;
}

export interface SecCompanyRow {
  ticker: string;
  cik: string;
  entity_name: string;
  display_name: string;
  cohort: "converter" | "cpg";
  substrate: string;
  filing_url: string;
  latest_fy: number;
  latest_filed: string;
  annuals: SecAnnualRow[];
}

export interface SecDataset {
  source_name: string;
  source_url: string;
  company_count: number;
  companies: SecCompanyRow[];
}

export interface EpaFacilityRow {
  facility_id: number;
  year: number;
  facility_name: string;
  parent_company: string;
  converter_ticker: string | null;
  city: string;
  state: string;
  naics_code: string;
  sector_label: string;
  latitude: number | null;
  longitude: number | null;
  fossil_co2e_mt: number;
  biogenic_co2_mt: number;
  yoy_fossil_pct: number | null;
}

export interface EpaSectorYearRow {
  year: number;
  sector_label: string;
  facility_count: number;
  fossil_co2e_mt: number;
  biogenic_co2_mt: number;
}

export interface EpaConverterYearRow {
  year: number;
  converter_ticker: string;
  facility_count: number;
  fossil_co2e_mt: number;
  biogenic_co2_mt: number;
}

export interface EpaDataset {
  source_name: string;
  source_url: string;
  latest_year: number;
  facility_count: number;
  facilities: EpaFacilityRow[];
  yearly_by_sector: EpaSectorYearRow[];
  yearly_by_converter: EpaConverterYearRow[];
}

export interface ResinBucketDef {
  key: keyof EmfResinMix;
  rate_key: keyof ResinScheduleRates;
  label: string;
}

export interface ResinScheduleRates {
  pet_bottles: number;
  rigid_hdpe_pp: number;
  pet_thermoforms_other: number;
  flexible_film: number;
  ps_eps_pvc_other: number;
  compostable: number;
  blended_plastic: number;
}

export interface ResinSchedule {
  key: string;
  label: string;
  rates_per_lb: ResinScheduleRates;
}

export interface ResinEprRatesConfig {
  source_note: string;
  buckets: ResinBucketDef[];
  schedules: Record<string, ResinSchedule>;
}

export interface RealSourceEntry {
  id: string;
  name: string;
  scope: string;
  period: string;
  record_count: number;
  url: string;
  portal_url: string;
}

export interface RealTableColumn {
  name: string;
  type: string;
  null_count: number;
  null_pct: number;
}

export interface RealTableInfo {
  name: string;
  row_count: number;
  column_count: number;
  columns: RealTableColumn[];
  sample_rows: Record<string, string | number | boolean | null>[];
}

export interface SourcesCatalog {
  generated_at_utc: string;
  database: string;
  sources: RealSourceEntry[];
  table_count: number;
  tables: RealTableInfo[];
}

export interface CpgEprExposureRow {
  company_name: string;
  category: string;
  sector: string;
  hq: string;
  ticker: string | null;
  sec_cohort: "cpg" | "converter" | null;
  latest_year: number;
  total_weight_mt: number;
  covered_weight_mt: number;
  covered_weight_lb: number;
  latest_pcr_pct: number;
  latest_d4r_pct: number | null;
  portfolio_disclosed: boolean;
  method: "17-Resin Mix" | "Blended Plastic";
  weighted_base_rate_per_lb: number;
  eco_mod_factor: number;
  effective_rate_per_lb: number;
  modeled_epr_fee_usd: number;
  fiscal_year: number | null;
  revenue_usd: number | null;
  operating_income_usd: number | null;
  epr_bps_of_revenue: number | null;
  epr_pct_of_op_income: number | null;
  filing_url: string | null;
}
