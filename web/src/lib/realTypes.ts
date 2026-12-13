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
  ebitda_margin_pct?: number | null;
  da_pct_rev?: number | null;
  capex_pct_rev?: number | null;
  roic_pct?: number | null;
  tangible_invested_capital_usd?: number | null;
  rotic_pct?: number | null;
  ebita_to_tangible_ic_pct?: number | null;
  gw_intangibles_pct_assets?: number | null;
  ebit_to_net_ppe_pct?: number | null;
  roa_ebit_pct?: number | null;
  net_margin_pct: number | null;
}

export interface SecCompanyRow {
  ticker: string;
  cik: string;
  entity_name: string;
  display_name: string;
  cohort: "converter" | "cpg" | "waste_operator";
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
  status?: string;
  effective_year?: number;
  pdf_url?: string;
  notes?: string;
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

export interface EpaPackagingYearRow {
  year: number;
  generated_kt: number;
  recycled_kt: number;
  composted_kt: number;
  combusted_kt: number;
  landfilled_kt: number;
  recycling_rate_pct: number;
  landfill_rate_pct: number;
  combustion_rate_pct: number;
}

export interface EpaPackagingMaterial {
  key: string;
  label: string;
  table_title: string;
  summary: {
    generation_1960_kt: number;
    generation_2018_kt: number;
    generation_multiple_1960_to_2018: number | null;
    landfilled_1960_kt: number;
    landfilled_peak_year: number;
    landfilled_peak_kt: number;
    landfilled_2018_kt: number;
    landfilled_vs_peak_pct: number;
    recycling_rate_1960_pct: number;
    recycling_rate_peak_year: number;
    recycling_rate_peak_pct: number;
    recycling_rate_2018_pct: number;
    share_of_2018_generation_pct: number;
    share_of_2018_landfilled_pct: number;
  };
  by_year: EpaPackagingYearRow[];
}

export interface EpaPackagingFateDataset {
  acquisition_method: string;
  source_name: string;
  source_url: string;
  national_overview_url: string;
  unit: string;
  latest_year: number;
  years: number[];
  us_total_msw_2018_kt: number;
  packaging_share_of_us_msw_2018_pct: number;
  us_all_msw_plastics_2018_generated_kt?: number;
  us_all_msw_plastics_2018_recycled_kt?: number;
  us_all_msw_plastics_2018_combusted_kt?: number;
  us_all_msw_plastics_2018_landfilled_kt?: number;
  us_all_msw_plastics_2018_recycling_rate_pct?: number;
  packaging_share_of_epa_generated_plastics_2018_pct?: number;
  packaging_share_of_epa_landfilled_plastics_2018_pct?: number;
  methodology_note: string;
  materials: EpaPackagingMaterial[];
}

export interface WarmFactorRow {
  material: string;
  category: string;
  ghg_mtco2e_per_short_ton: {
    source_reduction: number | null;
    recycling: number | null;
    landfilling: number | null;
    combustion: number | null;
    composting: number | null;
  };
  energy_mmbtu_per_short_ton: {
    source_reduction: number | null;
    recycling: number | null;
    landfilling: number | null;
    combustion: number | null;
    composting: number | null;
  };
  recycle_minus_landfill_mtco2e: number | null;
  source_reduction_minus_landfill_mtco2e: number | null;
}

export interface EpaWarmV16Dataset {
  acquisition_method: string;
  source_name: string;
  source_url: string;
  ghg_unit: string;
  energy_unit: string;
  materials: WarmFactorRow[];
}

export interface GhgrpWasteSubsectorRow {
  year: number;
  subsector_id: number;
  subsector_code: string;
  subsector_desc: string;
  facility_count: number;
  methane_ch4_co2e_mt: number;
  fossil_co2_mt: number;
  n2o_co2e_mt: number;
  non_biogenic_total_mt: number;
  biogenic_co2_mt: number;
}

export interface TopMunicipalLandfillRow {
  facility_id: number;
  facility_name: string;
  parent_company: string;
  city: string;
  state: string;
  methane_ch4_co2e_mt: number;
  non_biogenic_total_mt: number;
  biogenic_co2_mt: number;
}

export interface EpaGhgrpWasteDataset {
  acquisition_method: string;
  source_name: string;
  source_url: string;
  years: number[];
  latest_year: number;
  yearly_by_subsector: GhgrpWasteSubsectorRow[];
  top_municipal_landfills_2023: TopMunicipalLandfillRow[];
}

export interface SecWasteOperatorsDataset {
  acquisition_method: string;
  source_name: string;
  source_url: string;
  company_count: number;
  companies: SecCompanyRow[];
}

export interface NercQuarterRow {
  quarter: string;
  without_residuals_usd_per_ton: number;
  with_residuals_usd_per_ton: number;
  residual_drag_usd_per_ton: number;
  source_citation: string;
}

export interface DownstreamEconomicsDataset {
  generated_at_utc: string;
  epa_warm_v16: EpaWarmV16Dataset;
  epa_ghgrp_waste: EpaGhgrpWasteDataset;
  sec_waste_operators: SecWasteOperatorsDataset;
  published_benchmarks: {
    nerc_mrf_blended_value: {
      source_name: string;
      source_url: string;
      processing_cost_benchmarks: Array<{
        period: string;
        avg_processing_cost_usd_per_ton: number;
        source: string;
      }>;
      quarters: NercQuarterRow[];
    };
    eref_landfill_tipping_fees: {
      source_name: string;
      national_annual: Array<{ year: number; avg_tip_fee_usd_per_ton: number }>;
      regional_snapshot: Array<{ region: string; year: number; avg_tip_fee_usd_per_ton: number }>;
    };
    nrel_landfilled_plastics_2022: {
      us_total_plastic_waste_kt: number;
      landfilled_share_pct: number;
      total_landfilled_kt: number;
      estimated_lost_market_value_usd_billions: number;
      embodied_energy_ej_per_year: number;
      by_polymer: Array<{
        polymer: string;
        landfilled_kt: number;
        market_value_usd_per_ton_range: [number, number] | null;
      }>;
    };
    trp_residential_capture_2024: {
      recycled_pct: number;
      lost_at_household_pct: number;
      lost_at_mrf_pct: number;
      mrf_inbound_capture_efficiency_pct: number;
      typical_mrf_processing_cost_usd_per_ton_range: [number, number];
    };
  };
}

export interface DepositStateRow {
  state_abbr: string;
  state_name: string;
  deposit_cents: number;
  population_2024: number;
  rate_2023_pct: number | null;
  rate_2024_pct: number | null;
  rate_2025_pct: number | null;
  broader_recovery_estimate_pct?: number;
  notes: string;
}

export interface EprStateLawRow {
  state_abbr: string;
  state_name: string;
  enacted_year: number;
  statute: string;
  region: string;
  eref_tip_fee_usd_per_ton_range: [number, number];
  pro: string;
  has_bottle_bill: boolean;
  population_2024: number;
  fee_schedule_status?: string;
  published_schedule_label?: string;
  category_count?: number;
  schedule_pdf_url?: string | null;
}

export interface CaaEnactedStateMeta {
  state_abbr: string;
  state_name: string;
  statute: string;
  enacted_year: number;
  pro: string;
  schedule_status: "preliminary_2027" | "final_2027" | "early_fees_2027" | "not_published";
  schedule_label: string;
  category_count: number;
  effective_year: number | null;
  dollar_allocation_summary: string;
  pdf_url: string | null;
  portal_url: string;
  status_note: string;
}

export interface CaaCrossStateFormatRow {
  format: string;
  archetype_note: string;
  ca_2027_base: number;
  ca_2027_all_in: number;
  co_2027_final: number;
  or_2027_base: number;
  or_2027_final: number;
  wa_2027_early: number;
}

export interface CaaFeeLineItem {
  state: string;
  schedule_year: number;
  schedule_status: string;
  material_class: string;
  reporting_code: string | null;
  category: string;
  list_type: string;
  base_rate_usd_per_lb: number;
  surcharge_or_drawdown_usd_per_lb: number;
  final_rate_usd_per_lb: number;
  ppmf_component_fee_usd_per_unit?: number;
  has_plastic_component?: boolean;
  reuse_fee_usd_per_lb?: number;
  ppmf_weight_fee_usd_per_lb?: number;
}

export interface PolymerReferenceRateRow {
  polymer: string;
  reference_category: string;
  ca_code: string;
  ca_category: string;
  ca_2027_base: number;
  ca_2027_all_in: number;
  co_2027_final: number;
  or_2027_base: number;
  or_2027_final: number;
  us_epr_pop_weighted_usd_per_lb: number;
}

export interface CaComponentFeeSensitivityRow {
  archetype: string;
  unit_mass_g: number;
  units_per_lb: number;
  component_fee_usd_per_unit: number;
  effective_adder_usd_per_lb: number;
}

export interface CaaEprSchedulesDataset {
  generated_at_utc: string;
  source_name: string;
  source_url: string;
  total_published_line_items: number;
  enacted_states: CaaEnactedStateMeta[];
  cross_state_canonical_formats: CaaCrossStateFormatRow[];
  polymer_reference_rates?: PolymerReferenceRateRow[];
  california_component_fee_sensitivity?: CaComponentFeeSensitivityRow[];
  california_incentives_2027: {
    source_pdf_url: string;
    bonuses_usd_per_ton: Array<{
      bonus_type: string;
      target: string;
      "2027_usd_per_ton": number | null;
      "2028_usd_per_ton": number | null;
      "2029_usd_per_ton": number | null;
    }>;
    estimated_malus_usd_per_ton: Record<string, number>;
  };
  schedules: Record<
    string,
    {
      state: string;
      status: string;
      published_date: string;
      source_pdf_url: string;
      row_count: number;
      rows: CaaFeeLineItem[];
    }
  >;
}

export interface PoliticalEconomyDataset {
  generated_at_utc: string;
  us_population_2024: number;
  epa_sc_ghg_2023: {
    source_name: string;
    source_url: string;
    discount_rate_pct: number;
    cpi_u_2020_to_2025_factor?: number;
    ghgrp_ch4_gwp100: number;
    methodology_note: string;
    sc_co2_usd_per_mt: Record<string, number>;
    sc_ch4_usd_per_mt: Record<string, number>;
    sc_co2_2025_usd_per_mt_by_discount_rate?: Record<string, { usd_2020: number; usd_2025: number }>;
    sc_ch4_2025_usd_per_mt_by_discount_rate?: Record<string, { usd_2020: number; usd_2025: number }>;
  };
  us_deposit_systems: {
    source_name: string;
    national_comparison: {
      on_deposit_avg_recycling_pct: number;
      non_deposit_avg_recycling_pct: number;
      deposit_capture_multiple: number;
    };
    total_population_millions: number;
    us_population_share_pct: number;
    states: DepositStateRow[];
  };
  us_state_epr_laws: {
    source_name: string;
    total_population_millions: number;
    us_population_share_pct: number;
    combined_any_policy_population_millions: number;
    combined_any_policy_us_pop_share_pct: number;
    states: EprStateLawRow[];
    non_epr_comparison_benchmarks?: Array<{
      state_abbr: string;
      state_name: string;
      region: string;
      eref_tip_fee_usd_per_ton_range: [number, number];
      population_2024: number;
      note?: string;
    }>;
  };
}

export interface CpgRealDecouplingRow {
  ticker: string;
  company_name: string;
  start_year: number;
  end_year: number;
  latest_weight_mt: number;
  latest_pcr_pct: number | null;
  ca_2027_rate_per_lb: number;
  co_2027_rate_per_lb: number;
  or_2027_rate_per_lb: number;
  sector_cpi_series_id?: string;
  sector_cpi_label?: string;
  sector_cpi_window_chg_pct?: number;
  nominal_rev_chg_pct: number;
  real_cpiu_rev_chg_pct: number;
  real_food_rev_chg_pct: number;
  real_sector_rev_chg_pct?: number;
  cpi_u_window_chg_pct?: number;
  food_cpi_window_chg_pct?: number;
  plastic_wt_chg_pct: number;
  virgin_wt_chg_pct: number | null;
  latest_kg_per_1k_rev: number;
  nominal_kg_per_1k_chg_pct: number;
  real_cpiu_kg_per_1k_chg_pct: number;
  real_food_kg_per_1k_chg_pct: number;
  real_sector_kg_per_1k_chg_pct?: number;
  real_cpiu_virgin_per_1k_chg_pct: number | null;
  latest_virgin_t_per_1m_op_inc: number | null;
  decoupling_sign_flipped_by_cpiu: boolean;
  decoupling_sign_flipped_by_food_cpi: boolean;
  decoupling_sign_flipped_by_sector_cpi?: boolean;
  mda_cum_org_vol_pct?: number | null;
  mda_cum_tot_vol_pct?: number | null;
  mda_cum_fx_pct?: number | null;
  mda_org_vol_intensity_chg_pct?: number | null;
  mda_tot_vol_intensity_chg_pct?: number | null;
  mda_unit_case_intensity_chg_pct?: number | null;
  mda_sign_agrees_with_sector_cpi?: boolean | null;
}

export interface PolymerPigouvianRow {
  polymer: string;
  rate_usd_per_lb: number;
  usd_per_short_ton: number;
  usd_per_metric_tonne: number;
  nrel_landfilled_kt: number | null;
  nrel_bale_midpoint_usd_per_mt: number | null;
  epr_to_bale_value_ratio: number | null;
  warm_mfg_carbon_mtco2e_per_st: number | null;
  warm_rec_avoided_mtco2e_per_st: number | null;
  carbon_value_2025_usd_per_st: number | null;
  implied_carbon_price_sr_usd: number | null;
  implied_carbon_price_rec_usd: number | null;
  epr_to_carbon_value_ratio: number | null;
  epr_to_mrf_processing_ratio: number;
}

export interface CompositeMetricsDataset {
  macro_decoupling: {
    yearly_series: Array<{
      year: number;
      us_real_gdp_trillions_2015_usd: number;
      us_population_millions: number;
      us_co2_kg_per_2015_usd_gdp: number;
      world_co2_kg_per_2015_usd_gdp: number;
      cp_lb_per_capita: number;
      total_cp_gen_t_per_bn_gdp: number;
      total_cp_lf_t_per_bn_gdp: number;
      paper_gen_t_per_bn_gdp: number;
      paper_lf_t_per_bn_gdp: number;
      plastic_gen_t_per_bn_gdp: number;
      plastic_lf_t_per_bn_gdp: number;
    }>;
    summary?: {
      real_gdp_growth_1960_2018_pct: number;
      paper_pulled_from_landfills_1980_2018_mmt: number;
      paper_lf_per_gdp_1980_2018_chg_pct: number;
      plastic_lf_per_gdp_1980_2018_chg_pct: number;
      cp_peak_lb_per_capita: number;
      cp_peak_year: number;
    };
    windows: Record<
      string,
      {
        real_gdp_growth_pct: number;
        us_co2_intensity_chg_pct: number;
        world_co2_intensity_chg_pct: number;
        materials: Array<{
          material: string;
          e_gen_gdp: number | null;
          e_lf_gdp: number | null;
          e_gen_household_cons: number | null;
        }>;
      }
    >;
    incremental_capture_1980_2018: Array<{
      material: string;
      label: string;
      delta_generated_kt: number;
      delta_recycled_kt: number;
      delta_landfilled_kt: number;
      incremental_capture_pct: number | null;
      incremental_landfill_pct: number | null;
    }>;
  };
  cpg_real_decoupling: {
    consistent_2018_2025: {
      all_signatories: {
        company_count: number;
        weight_2018_mt: number;
        weight_2025_mt: number;
        weight_chg_pct: number;
        weighted_pcr_2018_pct: number;
        weighted_pcr_2025_pct: number;
        virgin_chg_pct: number;
      };
      brands_and_retailers_only: {
        company_count: number;
        weight_2018_mt: number;
        weight_2025_mt: number;
        weight_chg_pct: number;
        weighted_pcr_2018_pct: number;
        weighted_pcr_2025_pct: number;
        virgin_chg_pct: number;
      };
    };
    cpi_deflated_cpg_panel: CpgRealDecouplingRow[];
  };
  externality_ledger: {
    pricing_basis: string;
    sc_ghg_2025_usd_basis?: {
      deflator_method?: string;
      sc_co2_2025_usd_per_mt: number;
      sc_ch4_2025_usd_per_mt: number;
      sc_co2_2025_usd_cpiu?: number;
      sc_ch4_2025_usd_cpiu?: number;
      sc_co2_2020_usd_per_mt: number;
      sc_ch4_2020_usd_per_mt: number;
      gdp_deflator_factor?: number;
      cpi_u_factor: number;
    };
    value_chain_margins: Array<{
      layer: string;
      company_count: number;
      revenue_usd_b: number;
      operating_income_usd_b: number;
      median_op_margin_pct: number;
      weighted_op_margin_pct: number;
      median_ebitda_margin_pct?: number | null;
      median_da_pct_rev?: number | null;
      median_capex_pct_rev?: number | null;
      median_roic_pct?: number | null;
      median_rotic_pct?: number | null;
      rotic_valid_count?: number;
      median_ebita_tangible_ic_pct?: number | null;
      median_gw_intangibles_pct_assets?: number | null;
      median_ebit_net_ppe_pct?: number | null;
      median_roa_ebit_pct?: number | null;
    }>;
    upstream_plants: {
      active_facility_count: number;
      fossil_co2e_mmt: number;
      climate_externality_2025_usd_b: number;
      climate_externality_sensitivity_usd_b: Record<string, number>;
      matched_converter_facility_count: number;
      matched_converter_fossil_mmt: number;
      matched_converter_externality_2025_usd_b: number;
      converter_op_income_usd_b: number;
      matched_converter_externality_to_profit_pct: number;
      resin_plant_count: number;
      resin_plants_fossil_mmt: number;
      resin_externality_2025_usd_b: number;
      plastic_pkg_mfg_fossil_mmt: number;
      resin_to_plastic_mfg_multiple: number | null;
    };
    downstream_landfills: {
      ch4_co2e_mmt: number;
      physical_ch4_mmt: number;
      fossil_co2_mmt: number;
      gas_specific_externality_2025_usd_b: number;
      gas_specific_externality_2020_usd_basis_b: number;
      gas_specific_sensitivity_usd_b: Record<string, number>;
      naive_gwp100_co2e_externality_usd_b: number;
      naive_overstatement_multiple: number;
      big3_waste_op_income_usd_b: number;
      entity_boundary_note: string;
    };
    municipal_and_material_loss: {
      nrel_landfilled_metric_kt: number;
      nrel_landfilled_short_tons_kt: number;
      nrel_lost_plastic_value_2019_usd_b: number;
      municipal_plastic_tipping_2024_usd_b: number;
      eref_2024_tip_fee_usd_per_short_ton: number;
      eref_tip_fee_nominal_chg_2018_2024_pct: number;
      eref_tip_fee_real_cpiu_chg_2018_2024_pct: number;
      cpg_op_income_usd_b: number;
    };
  };
  pigouvian_and_bale_ratios: {
    total_cp_landfilled_2018_kt?: number;
    modeled_curbside_landfilled_2018_kt?: number;
    modeled_curbside_share_of_total_cp_pct?: number;
    polymer_pigouvian_ratios: PolymerPigouvianRow[];
    polymer_pigouvian_by_schedule?: Record<string, PolymerPigouvianRow[]>;
    stream_carbon_leverage: Array<{
      stream: string;
      landfilled_2018_kt: number;
      landfill_mass_share_of_total_cp_pct?: number;
      landfill_mass_share_pct: number;
      modeled_curbside_mass_share_pct?: number | null;
      avoided_mtco2e_per_st: number | null;
      uncaptured_mmtco2e_per_yr: number | null;
      carbon_opp_share_pct: number | null;
      carbon_to_mass_leverage: number | null;
      energy_saved_mmbtu_per_st: number | null;
      mmbtu_per_mtco2e: number | null;
      excluded_reason?: string | null;
    }>;
  };
  mrf_macro_correlations: {
    processing_cost_benchmark_usd_per_ton: number;
    correlations: {
      quarter_count: number;
      diff_pair_count_ex_2023_gap?: number;
      diff_pair_count_strictly_adjacent?: number;
      sample_note?: string;
      r_mrf_net_vs_wastepaper_wpu0912: number | null;
      p_mrf_net_vs_wastepaper_wpu0912?: number | null;
      r_diff_mrf_net_vs_wastepaper_wpu0912?: number | null;
      p_diff_mrf_net_vs_wastepaper_wpu0912?: number | null;
      r_diff_norm_mrf_net_vs_wastepaper_wpu0912?: number | null;
      p_diff_norm_mrf_net_vs_wastepaper_wpu0912?: number | null;
      r_diff_adj_mrf_net_vs_wastepaper_wpu0912?: number | null;
      p_diff_adj_mrf_net_vs_wastepaper_wpu0912?: number | null;
      r_mrf_net_vs_plastic_resin_wpu066: number | null;
      p_mrf_net_vs_plastic_resin_wpu066?: number | null;
      r_diff_mrf_net_vs_plastic_resin_wpu066?: number | null;
      p_diff_mrf_net_vs_plastic_resin_wpu066?: number | null;
      r_diff_norm_mrf_net_vs_plastic_resin_wpu066?: number | null;
      p_diff_norm_mrf_net_vs_plastic_resin_wpu066?: number | null;
      r_mrf_net_vs_corrugated_wpu091503: number | null;
      p_mrf_net_vs_corrugated_wpu091503?: number | null;
      r_mrf_net_vs_crude_oil_wpu0561: number | null;
      p_mrf_net_vs_crude_oil_wpu0561?: number | null;
    };
    quarters: Array<{
      quarter: string;
      without_residuals_usd_per_ton: number;
      with_residuals_usd_per_ton: number;
      residual_drag_usd_per_ton: number;
      contamination_tax_pct: number;
      mrf_coverage_ratio: number;
      net_mrf_gate_need_usd_per_ton: number;
    }>;
  };
  policy_incentives: {
    deposit_vs_non_deposit: {
      on_deposit_avg_pct: number;
      non_deposit_avg_pct: number;
      capture_multiple: number;
      ten_cent_states_avg_2025_pct: number | null;
      ten_cent_ex_ct_avg_2025_pct?: number | null;
      ten_cent_pop_weighted_2025_pct?: number | null;
      five_cent_states_avg_2025_pct: number | null;
      five_cent_pop_weighted_2025_pct?: number | null;
      connecticut_before_after_2023_to_2025: {
        rate_2023_pct_at_5c: number;
        rate_2024_pct_at_10c: number;
        rate_2025_pct_at_10c: number;
        pp_gain_2023_to_2025: number;
        caveat: string;
      };
      bottle_bill_population_millions: number;
      bottle_bill_us_pop_share_pct: number;
    };
    epr_legislation: {
      enacted_state_count: number;
      published_schedule_state_count?: number;
      full_program_schedule_state_count?: number;
      unpublished_state_count?: number;
      epr_population_millions: number;
      epr_us_pop_share_pct: number;
      combined_drs_or_epr_us_pop_share_pct: number;
    };
  };
}
