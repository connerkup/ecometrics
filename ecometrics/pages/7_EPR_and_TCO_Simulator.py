import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../../src")))

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from color_config import CSS_COLORS, get_financial_color, get_sustainability_color
from data_connector import load_esg_data, load_finance_data
from packagingco_insights.analysis.epr_economics import (
    PACKAGING_ARCHETYPES,
    PUBLIC_EPR_SCHEDULES,
    PackagingFormatSpec,
    build_2d_tco_sensitivity_grid,
    build_distance_sensitivity_curve,
    calculate_portfolio_epr_exposure,
    compare_packaging_swap,
    simulate_material_migration,
)

st.set_page_config(
    page_title="Statutory EPR & Landed-TCO Simulator - EcoMetrics",
    page_icon="📦",
    layout="wide",
)

st.title("📦 Statutory US EPR & Landed-TCO Simulator")
st.markdown(
    "Quantify state Extended Producer Responsibility (EPR) fee exposure on `PackagingCo` product lines, "
    "model incumbent-vs-alternative swap economics across freight distances, and simulate portfolio margin impact."
)
st.info(
    "**Public Reference Scope:** Operations data is synthetic multi-plant data (`PackagingCo` in `portfolio.duckdb`). "
    "Built-in fee schedules reflect public Circular Action Alliance (CAA) Oregon/Colorado 2026 rates and a "
    "modeled California SB 54 fee structure; every rate below can be edited directly in-table."
)


@st.cache_data(ttl=3600)
def load_simulator_inputs():
    finance_df, finance_status = load_finance_data()
    esg_df, esg_status = load_esg_data()
    return finance_df, esg_df, finance_status, esg_status


with st.spinner("Loading DuckDB financial and ESG tables..."):
    finance_data, esg_data, finance_status, esg_status = load_simulator_inputs()

if finance_data.empty:
    st.error(f"Financial data unavailable: {finance_status}")
    st.stop()

st.sidebar.success(f"Finance: {finance_status}")
if not esg_data.empty:
    st.sidebar.success(f"ESG: {esg_status}")

jurisdiction_keys = list(PUBLIC_EPR_SCHEDULES.keys())
jurisdiction_labels = {k: v.label for k, v in PUBLIC_EPR_SCHEDULES.items()}

tab1, tab2, tab3 = st.tabs(
    [
        "1. Portfolio EPR Exposure",
        "2. Material Swap & Logistics Radius TCO",
        "3. Portfolio Migration & Export",
    ]
)

with tab1:
    st.subheader("Portfolio EPR Liability & Margin Compression")
    c_ctrl1, c_ctrl2, c_ctrl3 = st.columns([2, 1, 1])
    with c_ctrl1:
        selected_jurisdiction = st.selectbox(
            "Statutory Fee Jurisdiction",
            options=jurisdiction_keys,
            format_func=lambda k: jurisdiction_labels[k],
            key="tab1_jurisdiction",
        )
    with c_ctrl2:
        covered_share_pct = st.slider(
            "Covered EPR Sales Share (%)",
            min_value=10,
            max_value=100,
            value=100,
            step=5,
            key="tab1_covered_share",
        )
    with c_ctrl3:
        apply_eco_mod = st.toggle(
            "Apply Eco-Modulation (PCR Bonus / Low-Recyclability Malus)",
            value=True,
            key="tab1_ecomod",
        )

    schedule = PUBLIC_EPR_SCHEDULES[selected_jurisdiction]
    portfolio_products = sorted(finance_data["product_line"].unique().tolist())
    rate_editor_df = pd.DataFrame(
        [
            {
                "Product Line": pl,
                "Base Rate ($/lb)": round(float(schedule.base_rates_per_lb.get(pl, 0.25)), 4),
            }
            for pl in portfolio_products
        ]
    )

    with st.expander("Edit Base EPR Fee Schedule ($/lb) & Public References", expanded=False):
        st.caption(schedule.source_note)
        edited_rates_df = st.data_editor(
            rate_editor_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "Product Line": st.column_config.TextColumn(disabled=True),
                "Base Rate ($/lb)": st.column_config.NumberColumn(
                    min_value=0.0, max_value=5.0, step=0.005, format="%.4f"
                ),
            },
            key=f"rate_editor_{selected_jurisdiction}",
        )
    custom_rates = {
        row["Product Line"]: float(row["Base Rate ($/lb)"])
        for _, row in edited_rates_df.iterrows()
    }

    exposure_df = calculate_portfolio_epr_exposure(
        finance_df=finance_data,
        esg_df=esg_data,
        jurisdiction=selected_jurisdiction,
        apply_eco_modulation=apply_eco_mod,
        custom_rates_per_lb=custom_rates,
        covered_share=covered_share_pct / 100.0,
    )

    total_rev = float(exposure_df["total_revenue"].sum())
    total_pre_profit = float(exposure_df["total_profit_margin"].sum())
    total_epr_fee = float(exposure_df["net_epr_fee_usd"].sum())
    total_post_profit = float(exposure_df["post_epr_profit_usd"].sum())
    total_eco_savings = float(exposure_df["eco_mod_savings_usd"].sum())
    pre_margin = (total_pre_profit / total_rev * 100.0) if total_rev > 0 else 0.0
    post_margin = (total_post_profit / total_rev * 100.0) if total_rev > 0 else 0.0

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Annualized Statutory EPR Fee", f"${total_epr_fee:,.0f}")
    k2.metric("EPR Share of Revenue", f"{(total_epr_fee / total_rev * 100.0) if total_rev > 0 else 0.0:.2f}%")
    k3.metric(
        "Post-EPR Net Margin",
        f"{post_margin:.2f}%",
        delta=f"{post_margin - pre_margin:+.2f} pp vs pre-EPR",
    )
    k4.metric("Net Eco-Modulation Impact", f"${total_eco_savings:+,.0f}")

    fig_margin = go.Figure()
    fig_margin.add_trace(
        go.Bar(
            name="Pre-EPR Net Margin (%)",
            x=exposure_df["product_line"],
            y=exposure_df["pre_epr_margin_pct"],
            marker_color=CSS_COLORS["primary"],
        )
    )
    fig_margin.add_trace(
        go.Bar(
            name="Post-EPR Net Margin (%)",
            x=exposure_df["product_line"],
            y=exposure_df["post_epr_margin_pct"],
            marker_color=get_financial_color("cost"),
        )
    )
    fig_margin.update_layout(
        barmode="group",
        title=f"Pre- vs Post-EPR Operating Margin by Product Line ({schedule.label})",
        yaxis_title="Net Margin (%)",
        xaxis_title="Product Line",
        height=420,
    )
    st.plotly_chart(fig_margin, use_container_width=True)

    display_cols = exposure_df[
        [
            "product_line",
            "covered_weight_lb",
            "base_rate_per_lb",
            "eco_mod_factor",
            "effective_rate_per_lb",
            "net_epr_fee_usd",
            "epr_pct_of_revenue",
            "pre_epr_margin_pct",
            "post_epr_margin_pct",
            "margin_compression_bps",
        ]
    ].rename(
        columns={
            "product_line": "Product Line",
            "covered_weight_lb": "Covered Weight (lb)",
            "base_rate_per_lb": "Base Rate ($/lb)",
            "eco_mod_factor": "Eco-Mod Factor",
            "effective_rate_per_lb": "Effective Rate ($/lb)",
            "net_epr_fee_usd": "Net EPR Fee ($)",
            "epr_pct_of_revenue": "EPR % Revenue",
            "pre_epr_margin_pct": "Pre-EPR Margin (%)",
            "post_epr_margin_pct": "Post-EPR Margin (%)",
            "margin_compression_bps": "Compression (bps)",
        }
    )
    st.dataframe(
        display_cols.style.format(
            {
                "Covered Weight (lb)": "{:,.0f}",
                "Base Rate ($/lb)": "${:.3f}",
                "Eco-Mod Factor": "{:.3f}x",
                "Effective Rate ($/lb)": "${:.3f}",
                "Net EPR Fee ($)": "${:,.0f}",
                "EPR % Revenue": "{:.2f}%",
                "Pre-EPR Margin (%)": "{:.2f}%",
                "Post-EPR Margin (%)": "{:.2f}%",
                "Compression (bps)": "{:.1f}",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

with tab2:
    st.subheader("Material Swap & Logistics Radius TCO Analyzer")
    preset_map = {
        "EPS Foam Shipper -> Nestable Molded Fiber": (
            "rigid_foam_shipper",
            "nestable_fiber_shipper",
        ),
        "Virgin PP Container -> High-PCR Paperboard Tub": (
            "virgin_pp_container",
            "pcr_paperboard_container",
        ),
        "Flint Glass Bottle -> Beverage Aluminum Can": (
            "glass_bottle_standard",
            "aluminum_can_standard",
        ),
    }

    p_col1, p_col2, p_col3 = st.columns([2, 1, 1])
    with p_col1:
        selected_preset = st.selectbox(
            "Packaging Swap Archetype Preset",
            options=list(preset_map.keys()),
            key="tab2_preset",
        )
    with p_col2:
        swap_jurisdiction = st.selectbox(
            "EPR Schedule",
            options=jurisdiction_keys,
            format_func=lambda k: jurisdiction_labels[k],
            key="tab2_jurisdiction",
        )
    with p_col3:
        swap_eco_mod = st.toggle("Eco-Modulation", value=True, key="tab2_ecomod")

    inc_default_key, alt_default_key = preset_map[selected_preset]
    inc_default = PACKAGING_ARCHETYPES[inc_default_key]
    alt_default = PACKAGING_ARCHETYPES[alt_default_key]
    material_categories = list(PUBLIC_EPR_SCHEDULES[swap_jurisdiction].base_rates_per_lb.keys())

    col_inc, col_alt, col_lane = st.columns(3)
    with col_inc:
        st.markdown("**Incumbent Format**")
        inc_cat = st.selectbox(
            "Incumbent EPR Category",
            options=material_categories,
            index=material_categories.index(inc_default.material_category),
            key=f"inc_cat_{selected_preset}",
        )
        inc_bom = st.number_input(
            "Incumbent Unit BOM ($)",
            min_value=0.01,
            max_value=50.0,
            value=float(inc_default.unit_bom_usd),
            step=0.05,
            key=f"inc_bom_{selected_preset}",
        )
        inc_wt = st.number_input(
            "Incumbent Weight (kg/unit)",
            min_value=0.001,
            max_value=20.0,
            value=float(inc_default.unit_weight_kg),
            step=0.01,
            format="%.3f",
            key=f"inc_wt_{selected_preset}",
        )
        inc_upp = st.number_input(
            "Incumbent Units / Pallet",
            min_value=1,
            max_value=20000,
            value=int(inc_default.units_per_pallet),
            step=12,
            key=f"inc_upp_{selected_preset}",
        )
        inc_pcr = st.slider(
            "Incumbent PCR (%)",
            0,
            100,
            int(inc_default.recycled_content_pct),
            key=f"inc_pcr_{selected_preset}",
        )

    with col_alt:
        st.markdown("**Alternative Format**")
        alt_cat = st.selectbox(
            "Alternative EPR Category",
            options=material_categories,
            index=material_categories.index(alt_default.material_category),
            key=f"alt_cat_{selected_preset}",
        )
        alt_bom = st.number_input(
            "Alternative Unit BOM ($)",
            min_value=0.01,
            max_value=50.0,
            value=float(alt_default.unit_bom_usd),
            step=0.05,
            key=f"alt_bom_{selected_preset}",
        )
        alt_wt = st.number_input(
            "Alternative Weight (kg/unit)",
            min_value=0.001,
            max_value=20.0,
            value=float(alt_default.unit_weight_kg),
            step=0.01,
            format="%.3f",
            key=f"alt_wt_{selected_preset}",
        )
        alt_upp = st.number_input(
            "Alternative Units / Pallet",
            min_value=1,
            max_value=20000,
            value=int(alt_default.units_per_pallet),
            step=12,
            key=f"alt_upp_{selected_preset}",
        )
        alt_pcr = st.slider(
            "Alternative PCR (%)",
            0,
            100,
            int(alt_default.recycled_content_pct),
            key=f"alt_pcr_{selected_preset}",
        )

    with col_lane:
        st.markdown("**Freight & Demand Parameters**")
        haul_distance = st.slider("One-Way Haul Distance (miles)", 50, 2000, 600, step=50)
        freight_rate = st.number_input(
            "FTL Freight Rate ($/mile)", min_value=1.0, max_value=10.0, value=3.25, step=0.10
        )
        pallets_per_truck = st.slider("Pallets per FTL Truck", 18, 30, 26)
        annual_units = st.number_input(
            "Annual Demand (units)", min_value=10000, max_value=50000000, value=1000000, step=100000
        )
        carbon_price = st.slider("Optional Shadow Carbon Price ($/t CO2e)", 0, 150, 0, step=10)

    inc_spec = PackagingFormatSpec(
        name="Incumbent",
        material_category=inc_cat,
        unit_bom_usd=float(inc_bom),
        unit_weight_kg=float(inc_wt),
        units_per_pallet=int(inc_upp),
        pallets_per_truckload=int(pallets_per_truck),
        recycled_content_pct=float(inc_pcr),
        recycling_rate_pct=float(inc_default.recycling_rate_pct),
        co2e_kg_per_unit=float(inc_default.co2e_kg_per_unit),
    )
    alt_spec = PackagingFormatSpec(
        name="Alternative",
        material_category=alt_cat,
        unit_bom_usd=float(alt_bom),
        unit_weight_kg=float(alt_wt),
        units_per_pallet=int(alt_upp),
        pallets_per_truckload=int(pallets_per_truck),
        recycled_content_pct=float(alt_pcr),
        recycling_rate_pct=float(alt_default.recycling_rate_pct),
        co2e_kg_per_unit=float(alt_default.co2e_kg_per_unit),
    )

    swap_res = compare_packaging_swap(
        inc_spec,
        alt_spec,
        freight_distance_miles=float(haul_distance),
        freight_rate_per_mile_usd=float(freight_rate),
        annual_units=int(annual_units),
        jurisdiction=swap_jurisdiction,
        apply_eco_modulation=swap_eco_mod,
        carbon_price_per_tonne_usd=float(carbon_price),
    )

    be = swap_res["breakeven"]
    if be["status"] == "cheaper_at_origin":
        be_display = "0 mi (wins at origin)"
    elif be["status"] == "breakeven_exists" and be["breakeven_miles"] is not None:
        be_display = f"{be['breakeven_miles']:,.0f} mi"
    else:
        be_display = "No freight crossover"

    s1, s2, s3, s4 = st.columns(4)
    s1.metric(
        "Landed TCO Delta / 1k Units",
        f"${swap_res['net_savings_per_1k']:+,.2f}",
        delta="Positive = Alternative saves",
    )
    s2.metric("Annual EBITDA Impact", f"${swap_res['annual_ebitda_impact_usd']:+,.0f}")
    s3.metric("Break-Even Freight Radius", be_display)
    s4.metric(
        "Annual CO2e Reduction",
        f"{swap_res['annual_co2e_reduction_kg'] / 1000.0:+,.1f} t",
        delta=f"{swap_res['co2e_reduction_pct']:+.1f}%",
    )

    ch1, ch2 = st.columns(2)
    with ch1:
        components = ["BOM", "Freight", "Warehousing", "Statutory EPR", "Carbon Shadow"]
        inc_vals = [
            swap_res["incumbent"]["bom_per_1k"],
            swap_res["incumbent"]["freight_per_1k"],
            swap_res["incumbent"]["warehouse_per_1k"],
            swap_res["incumbent"]["epr_per_1k"],
            swap_res["incumbent"]["carbon_per_1k"],
        ]
        alt_vals = [
            swap_res["alternative"]["bom_per_1k"],
            swap_res["alternative"]["freight_per_1k"],
            swap_res["alternative"]["warehouse_per_1k"],
            swap_res["alternative"]["epr_per_1k"],
            swap_res["alternative"]["carbon_per_1k"],
        ]
        fig_stack = go.Figure()
        for idx, comp in enumerate(components):
            fig_stack.add_trace(
                go.Bar(
                    name=comp,
                    x=["Incumbent", "Alternative"],
                    y=[inc_vals[idx], alt_vals[idx]],
                )
            )
        fig_stack.update_layout(
            barmode="stack",
            title=f"Landed TCO Stack per 1,000 Units ({haul_distance} mi)",
            yaxis_title="USD per 1,000 Units ($)",
            height=420,
        )
        st.plotly_chart(fig_stack, use_container_width=True)

    with ch2:
        distances = np.linspace(0, 1800, 37)
        curve_df = build_distance_sensitivity_curve(
            inc_spec,
            alt_spec,
            distances_miles=distances,
            freight_rate_per_mile_usd=float(freight_rate),
            jurisdiction=swap_jurisdiction,
            apply_eco_modulation=swap_eco_mod,
            carbon_price_per_tonne_usd=float(carbon_price),
        )
        fig_curve = go.Figure()
        fig_curve.add_trace(
            go.Scatter(
                x=curve_df["distance_miles"],
                y=curve_df["incumbent_tco_per_1k"],
                mode="lines",
                name="Incumbent Landed TCO / 1k",
                line=dict(color=get_financial_color("cost"), width=3),
            )
        )
        fig_curve.add_trace(
            go.Scatter(
                x=curve_df["distance_miles"],
                y=curve_df["alternative_tco_per_1k"],
                mode="lines",
                name="Alternative Landed TCO / 1k",
                line=dict(color=get_sustainability_color("recycled"), width=3),
            )
        )
        if be["breakeven_miles"] is not None and 0 <= be["breakeven_miles"] <= 1800:
            fig_curve.add_vline(
                x=be["breakeven_miles"],
                line_dash="dash",
                line_color=CSS_COLORS["primary-dark"],
                annotation_text=f"Break-even: {be['breakeven_miles']:.0f} mi",
            )
        fig_curve.update_layout(
            title="Logistics Radius Crossover (TCO vs Haul Distance)",
            xaxis_title="One-Way Freight Distance (miles)",
            yaxis_title="Landed TCO per 1,000 Units ($)",
            height=420,
        )
        st.plotly_chart(fig_curve, use_container_width=True)

    sens_distances = [100, 300, 600, 900, 1200, 1500]
    base_bom = max(0.05, float(alt_bom))
    bom_deltas = [round(base_bom * pct, 4) for pct in (-0.20, -0.10, 0.0, 0.10, 0.20)]
    grid_df = build_2d_tco_sensitivity_grid(
        inc_spec,
        alt_spec,
        distances_miles=sens_distances,
        bom_deltas_usd=bom_deltas,
        freight_rate_per_mile_usd=float(freight_rate),
        jurisdiction=swap_jurisdiction,
        apply_eco_modulation=swap_eco_mod,
        carbon_price_per_tonne_usd=float(carbon_price),
    )
    fig_heat = go.Figure(
        data=go.Heatmap(
            z=grid_df.values,
            x=[f"{int(d)} mi" for d in grid_df.columns],
            y=[f"{d:+.3f} $/u" for d in grid_df.index],
            colorscale="RdYlGn",
            zmid=0.0,
            text=np.round(grid_df.values, 1),
            texttemplate="%{text}",
            colorbar=dict(title="Savings $/1k"),
        )
    )
    fig_heat.update_layout(
        title="2D Sensitivity: Net Savings ($ per 1k units) across Distance x Alternative BOM Delta",
        xaxis_title="Freight Distance",
        yaxis_title="Alternative Unit BOM Delta ($/unit)",
        height=360,
    )
    st.plotly_chart(fig_heat, use_container_width=True)

with tab3:
    st.subheader("Portfolio Migration Scenario & Executive Export")
    f_col1, f_col2 = st.columns(2)
    with f_col1:
        selected_region = st.selectbox(
            "Filter Region",
            options=["All"] + sorted(finance_data["region"].unique().tolist()),
            key="tab3_region",
        )
    with f_col2:
        selected_segment = st.selectbox(
            "Filter Customer Segment",
            options=["All"] + sorted(finance_data["customer_segment"].unique().tolist()),
            key="tab3_segment",
        )

    filtered_fin = finance_data.copy()
    if selected_region != "All":
        filtered_fin = filtered_fin[filtered_fin["region"] == selected_region]
    if selected_segment != "All":
        filtered_fin = filtered_fin[filtered_fin["customer_segment"] == selected_segment]

    m_col1, m_col2, m_col3 = st.columns(3)
    with m_col1:
        mig_jurisdiction = st.selectbox(
            "Target Jurisdiction",
            options=jurisdiction_keys,
            format_func=lambda k: jurisdiction_labels[k],
            key="tab3_jurisdiction",
        )
        migration_pct = st.slider("Plastic Containers -> Paper Migration (%)", 0, 100, 50, step=5)
    with m_col2:
        bom_cost_delta_pct = st.slider("Migrated BOM Unit Cost Delta (%)", -10, 25, 6, step=1)
        weight_ratio = st.slider("Target / Source Weight Ratio", 0.70, 1.40, 1.05, step=0.05)
    with m_col3:
        freight_cube_savings = st.slider(
            "Nesting / Cube OpEx Savings on Migrated Share (%)", 0, 20, 4, step=1
        )
        emissions_reduction = st.slider(
            "Production Emissions Reduction on Migrated Share (%)", 0, 80, 40, step=5
        )

    mig_res = simulate_material_migration(
        finance_df=filtered_fin,
        esg_df=esg_data,
        source_product_line="Plastic Containers",
        target_product_line="Paper Packaging",
        migration_pct=float(migration_pct),
        bom_cost_delta_pct=float(bom_cost_delta_pct),
        weight_ratio=float(weight_ratio),
        freight_cube_savings_pct_of_opex=float(freight_cube_savings),
        emissions_reduction_pct=float(emissions_reduction),
        jurisdiction=mig_jurisdiction,
        apply_eco_modulation=True,
    )

    m = mig_res["metrics"]
    mk1, mk2, mk3, mk4 = st.columns(4)
    mk1.metric("Post-Migration EPR Fee", f"${m['post_migration_epr_fee_usd']:,.0f}", delta=f"${m['epr_fee_delta_usd']:+,.0f}")
    mk2.metric("Net EBITDA Delta", f"${m['net_ebitda_delta_usd']:+,.0f}")
    mk3.metric(
        "Post-EPR Portfolio Margin",
        f"{m['post_migration_margin_pct']:.2f}%",
        delta=f"{m['post_migration_margin_pct'] - m['baseline_post_epr_margin_pct']:+.2f} pp",
    )
    mk4.metric("Emissions Delta (CO2e)", f"{m['emissions_delta_kg_co2'] / 1000.0:+,.0f} t")

    c_tbl, c_wf = st.columns([1.15, 1])
    with c_tbl:
        st.dataframe(mig_res["summary_table"], use_container_width=True, hide_index=True)

    with c_wf:
        epr_savings = -m["epr_fee_delta_usd"]
        cogs_impact = -m["cogs_delta_usd"]
        opex_savings = -m["opex_delta_usd"]
        fig_wf = go.Figure(
            go.Waterfall(
                orientation="v",
                measure=["absolute", "relative", "relative", "relative", "total"],
                x=[
                    "Baseline Post-EPR Profit",
                    "EPR Fee Reduction",
                    "BOM / COGS Delta",
                    "Freight / Cube Savings",
                    "Post-Migration Profit",
                ],
                y=[
                    m["baseline_post_epr_profit_usd"],
                    epr_savings,
                    cogs_impact,
                    opex_savings,
                    0,
                ],
                connector={"line": {"color": CSS_COLORS["secondary-dark"]}},
            )
        )
        fig_wf.update_layout(
            title="Annual Portfolio EBITDA Bridge ($)",
            yaxis_title="USD ($)",
            height=400,
        )
        st.plotly_chart(fig_wf, use_container_width=True)

    dl1, dl2 = st.columns(2)
    with dl1:
        st.download_button(
            "Download Migration Summary (CSV)",
            data=mig_res["summary_table"].to_csv(index=False),
            file_name=f"ecometrics_epr_migration_{mig_jurisdiction}.csv",
            mime="text/csv",
        )
    with dl2:
        scenario_payload = {
            "jurisdiction": mig_jurisdiction,
            "region_filter": selected_region,
            "segment_filter": selected_segment,
            "migration_pct": migration_pct,
            "bom_cost_delta_pct": bom_cost_delta_pct,
            "weight_ratio": weight_ratio,
            "freight_cube_savings_pct_of_opex": freight_cube_savings,
            "emissions_reduction_pct": emissions_reduction,
            "metrics": m,
        }
        st.download_button(
            "Download Scenario Spec (JSON)",
            data=json.dumps(scenario_payload, indent=2),
            file_name=f"ecometrics_scenario_{mig_jurisdiction}.json",
            mime="application/json",
        )
