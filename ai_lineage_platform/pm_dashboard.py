import streamlit as st
import pandas as pd
import json
import os
import time
import plotly.graph_objects as go
from datetime import datetime

# --- PAGE CONFIG ---
st.set_page_config(page_title="Live Lineage & RCA | PM Dashboard", layout="wide")

# --- PREMIUM STYLING ---
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;600&display=swap');
    
    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
        color: #1f2937;
        background-color: #ffffff;
    }
    
    .main { background: #f9fafb; }
    
    /* Business Cards */
    .card {
        background: #ffffff;
        padding: 24px;
        border-radius: 8px;
        border: 1px solid #e5e7eb;
        box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        margin-bottom: 20px;
    }
    
    /* Lineage Flow Pills */
    .pill {
        display: inline-block;
        padding: 6px 12px;
        border-radius: 20px;
        font-size: 0.85rem;
        font-weight: 600;
        margin-right: 8px;
        color: #374151;
        border: 1px solid #e5e7eb;
    }
    
    .arrow {
        color: #9ca3af;
        font-size: 1.2rem;
        margin: 0 12px;
        vertical-align: middle;
    }
    
    .header-title {
        color: #111827;
        font-size: 1.8rem;
        font-weight: 700;
        letter-spacing: -0.5px;
    }
    
    .metric-label { font-size: 0.85rem; color: #6b7280; font-weight: 500; text-transform: uppercase; letter-spacing: 0.05em; }
    .metric-value { font-size: 1.8rem; font-weight: 700; color: #111827; }
</style>
""", unsafe_allow_html=True)

# --- GLOBAL SETTINGS ---
REFRESH_RATE = 30 # seconds

# --- DATA FALLBACK ---
DEMO_IMPACT = [
    {
        "table_name": "sales.gold.regional_summary",
        "domain": "Sales",
        "status": "STALE",
        "freshness_risk": 95,
        "last_write": "2026-02-11T12:00:00Z",
        "pipeline": "PL_GOLD_SALES",
        "failure_bucket": "Freshness Breach",
        "rca_summary": "Daily batch job delayed due to upstream source unavailability.",
        "suggested_remediation": "Check DailySourceIngest activity in ADF.",
        "downstream_tables": ["finance.gold.pnl_report"],
        "impacted_reports": [{"report_name": "Executive Sales Review"}]
    },
    {
        "table_name": "finance.gold.pnl_report",
        "domain": "Finance",
        "status": "AT_RISK",
        "freshness_risk": 80,
        "last_write": "2026-02-11T13:00:00Z",
        "pipeline": "PL_FINANCE_AGG",
        "failure_bucket": "Upstream Failure",
        "rca_summary": "Affected by staleness in sales.gold.regional_summary.",
        "suggested_remediation": "Resolve upstream sales pipeline.",
        "downstream_tables": [],
        "impacted_reports": [{"report_name": "Annual Finance Audit"}]
    }
]

# --- CORE FUNCTIONS ---
def safe_load_json(filepath, retries=3):
    """Safely load JSON with retries to handle file write race conditions."""
    for i in range(retries):
        try:
            with open(filepath, 'r') as f:
                return json.load(f)
        except (json.JSONDecodeError, FileNotFoundError, IOError):
            time.sleep(0.1)
    return []

def load_data():
    impact_map = {}
    total_tables_detected = []
    
    # 1. Load Impacted Tables (The ones with issues)
    if os.path.exists("impact_analysis.json"):
        raw_impact = safe_load_json("impact_analysis.json")
        for item in raw_impact:
            impact_map[item['table_name']] = item

    # 2. Extract ALL tables from the lineage graph to show true SLA baseline
    if os.path.exists("lineage_state.json"):
        state = safe_load_json("lineage_state.json")
        if state: # Check if load succeeded
            nodes = state.get('graph', {}).get('nodes', [])
            for n in nodes:
                if n.get('type') == 'UC_TABLE':
                    tbl_name = n.get('id', '').replace('uc::', '').replace('::', '.')
                    # If table is in impact, use that. Otherwise, it's Healthy.
                    if tbl_name in impact_map:
                        total_tables_detected.append(impact_map[tbl_name])
                    else:
                        total_tables_detected.append({
                            "table_name": tbl_name,
                            "domain": tbl_name.split('.')[0] if '.' in tbl_name else "Unknown",
                            "status": "HEALTHY",
                            "freshness_risk": 0,
                            "last_write": "Normal Operation",
                            "pipeline": "Active Ingestion",
                            "failure_bucket": "None",
                            "rca_summary": "Operating within SLA metrics.",
                            "suggested_remediation": "N/A",
                            "downstream_tables": [],
                            "impacted_reports": []
                        })
    
    # Fallback to demo only if no files found
    if not total_tables_detected:
        total_tables_detected = DEMO_IMPACT

    remed_data = {}
    if os.path.exists("remediation_plan.json"):
        raw_remed = safe_load_json("remediation_plan.json")
        for item in raw_remed:
            remed_data[item['table_name']] = item
    
    return pd.DataFrame(total_tables_detected), remed_data

def get_status_cfg(status):
    # Solid, professional colors for light mode
    if status == "HEALTHY": return {"color": "#065f46", "bg": "#d1fae5"} # Green-800 on Green-100
    if status in ["STALE", "FAILED"]: return {"color": "#991b1b", "bg": "#fee2e2"} # Red-800 on Red-100
    return {"color": "#92400e", "bg": "#fef3c7"} # Amber-800 on Amber-100

def render_lineage_flow(table_name, df):
    """Renders a linear horizontal flow using custom HTML."""
    path = []
    
    # Simple discovery of parent (heuristic: first table that lists this as downstream)
    parent = df[df['downstream_tables'].apply(lambda dt: table_name in dt)]
    if not parent.empty:
        p_row = parent.iloc[0]
        path.append({"name": p_row['table_name'], "status": p_row['status']})
    
    # Current Table
    curr = df[df['table_name'] == table_name]
    if not curr.empty:
        c_row = curr.iloc[0]
        path.append({"name": c_row['table_name'], "status": c_row['status'], "current": True})
        
        # Downstream
        for ds in c_row['downstream_tables']:
            ds_meta = df[df['table_name'] == ds]
            ds_status = ds_meta['status'].iloc[0] if not ds_meta.empty else "HEALTHY"
            path.append({"name": ds, "status": ds_status})

    html = '<div style="margin: 20px 0;">'
    for i, item in enumerate(path):
        cfg = get_status_cfg(item['status'])
        border = "2px solid #58a6ff" if item.get('current') else "1px solid rgba(255,255,255,0.1)"
        label = item['name'].split('.')[-1].upper()
        
        html += f'<span class="pill" style="background:{cfg["bg"]}; border:{border}; color:{cfg["color"]}">{label}</span>'
        if i < len(path) - 1:
            html += '<span class="arrow">➔</span>'
    html += '</div>'
    st.markdown(html, unsafe_allow_html=True)

# --- MAIN APP ---
def main():
    # 1. Real-time Auto-Refresh Header
    col_h1, col_h2 = st.columns([3, 1])
    with col_h1:
        st.markdown('<div class="header-title">🛡️ LIVE IMPACT ANALYSIS</div>', unsafe_allow_html=True)
    with col_h2:
        st.markdown(f'<div style="text-align:right; margin-top:10px;"><span class="pulse"></span><span style="color:#8b949e; font-size:0.9rem;">Live Refresh: {REFRESH_RATE}s</span></div>', unsafe_allow_html=True)

    # 2. Data Load (Real-time Sync)
    df, remed_map = load_data()
    
    # Sort by Risk (Safe Check)
    if not df.empty and "freshness_risk" in df.columns:
        df = df.sort_values(by="freshness_risk", ascending=False)
    elif df.empty:
        st.warning("No data detected. Waiting for discovery engine...")

    # 3. Sidebar Filters
    st.sidebar.markdown("### 🔍 MONITORING FILTERS")
    
    # Static list of possible statuses for better UI stability
    ALL_POSSIBLE_STATUSES = ["HEALTHY", "STALE", "AT_RISK", "FAILED", "SUSPICIOUS"]
    
    # Get current statuses in data to suggest defaults (exclude HEALTHY from default focus)
    status_filter = st.sidebar.multiselect(
        "Status Focus", 
        ALL_POSSIBLE_STATUSES, 
        default=[s for s in ALL_POSSIBLE_STATUSES if s in df['status'].unique() and s != "HEALTHY"] 
        if not df.empty and any(s != "HEALTHY" for s in df['status'].unique()) 
        else ["STALE", "AT_RISK", "SUSPICIOUS"]
    )
    
    domain_filter = st.sidebar.multiselect(
        "Domain", 
        df['domain'].unique() if not df.empty else ["Sales", "Finance"], 
        default=df['domain'].unique() if not df.empty else []
    )
    
    # Real-time toggle
    realtime_enabled = st.sidebar.toggle("Auto-Refresh Sync", value=True)
    
    filtered_df = df[
        (df['status'].isin(status_filter)) &
        (df['domain'].isin(domain_filter))
    ] if not df.empty else pd.DataFrame()

    # 4. Executive HUD (Heads-Up Display)
    # Refined SLA Logic: 
    # - Compliance: Percentage of tables NOT Stale/Failed.
    # - Health: Percentage of tables perfectly Healthy.
    total = len(df) if not df.empty else 1
    stale_count = len(df[df["status"].isin(["STALE", "FAILED"])]) if not df.empty else 0
    healthy_count = len(df[df["status"] == "HEALTHY"]) if not df.empty else 0
    at_risk_count = len(df[df["status"].isin(["AT_RISK", "SUSPICIOUS"])]) if not df.empty else 0
    
    compliance_val = ((total - stale_count) / total) * 100
    health_val = (healthy_count / total) * 100

    hud_cols = st.columns(3)
    hud_cols[0].markdown(f'<div class="card"><div class="metric-value">{len(df)}</div><div class="metric-label">Assets Monitored</div></div>', unsafe_allow_html=True)
    
    # SLA Compliance
    comp_color = "#059669" if compliance_val >= 99 else "#d97706" if compliance_val >= 95 else "#dc2626"
    hud_cols[1].markdown(f'<div class="card"><div class="metric-value" style="color:{comp_color}">{compliance_val:.1f}%</div><div class="metric-label">SLA Compliance</div></div>', unsafe_allow_html=True)
    
    # Incidents Count
    inc_color = "#dc2626" if stale_count > 0 else "#6b7280"
    hud_cols[2].markdown(f'<div class="card"><div class="metric-value" style="color:{inc_color}">{stale_count}</div><div class="metric-label">Active Incidents</div></div>', unsafe_allow_html=True)


    # 5. Real-Time Result List
    st.markdown("### 🚦 ACTIVE DATA INCIDENTS")
    
    # Filter out Healthy items from high-priority incident list section
    incidents_df = filtered_df[filtered_df['status'] != "HEALTHY"]
    
    if incidents_df.empty:
        st.success("No active data incidents detected in selected focus areas.")
    else:
        for idx, row in incidents_df.iterrows():
            status = row['status']
            cfg = get_status_cfg(status)
            
            with st.container():
                st.markdown(f"""
                <div class="card">
                    <div style="display:flex; justify-content:space-between; align-items:center;">
                        <div>
                            <span style="font-size:1.1rem; font-weight:600; color:#111827;">{row['table_name']}</span>
                            <br/><span style="color:#6b7280; font-size:0.85rem;">Pipeline: {row['pipeline']} | Domain: {row['domain']}</span>
                        </div>
                        <div style="text-align:right;">
                            <span style="background:{cfg['bg']}; color:{cfg['color']}; padding:4px 12px; border-radius:12px; font-weight:600; border:1px solid {cfg['color']}20;">{status}</span>
                            <br/><span style="color:#6b7280; font-size:0.8rem;">Risk: {row['freshness_risk']}%</span>
                        </div>
                    </div>
                </div>
                """, unsafe_allow_html=True)
                
                # Nested Details (Simplified Lineage + RCA)
                with st.expander("Deep-Dive Lineage & RCA"):
                    # Lineage Flow (The Arrow UI)
                    st.markdown("**Lineage Flow Analysis**")
                    render_lineage_flow(row['table_name'], df)
                    
                    c1, c2 = st.columns([1, 1])
                    with c1:
                        st.markdown(f"#### 🔍 Root Cause")
                        st.error(f"**{row.get('failure_bucket')}**\n\n{row.get('rca_summary')}")
                        st.info(f"**Recommendation:** {row.get('suggested_remediation')}")
                    
                    with c2:
                        remed = remed_map.get(row['table_name'])
                        if remed:
                            st.markdown(f"#### 🛠️ Live Fix Strategy")
                            st.success(remed.get('proposed_fix'))
                            stub = remed.get('pr_stub', {})
                            if 'sql' in stub: st.code(stub['sql'], language='sql')
                            elif 'manual_action' in stub: st.write(stub['manual_action'])
                        
                        reports = row.get('impacted_reports', [])
                        if reports:
                            st.markdown("#### 📊 Downstream Impact")
                            for r in reports:
                                st.markdown(f"🔴 **Report:** {r['report_name']}")

    # 6. Auto-Refresh Logic
    if realtime_enabled:
        time.sleep(REFRESH_RATE)
        st.rerun()

if __name__ == "__main__":
    main()
