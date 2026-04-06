import streamlit as st
import pandas as pd
import json
import os
from datetime import datetime
from streamlit_agraph import agraph, Node, Edge, Config
import plotly.graph_objects as go

# --- CONFIGURATION & STYLING ---
st.set_page_config(page_title="AI-Enhanced Lineage & RCA Dashboard", layout="wide")

COLOR_PALETTE = {
    "HEALTHY": "#10B981",    # Emerald Green
    "STALE": "#EF4444",      # Red
    "AT_RISK": "#EF4444",    # Red
    "SUSPICIOUS": "#FF4B2B", # Orange/Coral
    "FAILED": "#EF4444",     # Red
    "NEUTRAL": "#58a6ff"     # Blue
}

st.markdown(f"""
    <style>
    .main {{ background-color: #0e1117; }}
    .stHeader {{ color: #58a6ff; font-weight: bold; }}
    .risk-high {{ color: #EF4444; font-weight: bold; }}
    .risk-medium {{ color: #FF4B2B; font-weight: bold; }}
    .risk-low {{ color: #10B981; font-weight: bold; }}
    .card {{
        background-color: #161b22;
        padding: 20px;
        border-radius: 10px;
        border: 1px solid #30363d;
        margin-bottom: 15px;
    }}
    </style>
""", unsafe_allow_html=True)

# --- DATA LOADING FUNCTIONS ---
@st.cache_data
def load_json_data(file_path):
    if not os.path.exists(file_path):
        return []
    try:
        with open(file_path, 'r') as f:
            return json.load(f)
    except Exception as e:
        st.error(f"Error loading {file_path}: {e}")
        return []

# --- UI COMPONENTS ---
def render_freshness_gauge(risk_score):
    fig = go.Figure(go.Indicator(
        mode = "gauge+number",
        value = risk_score,
        domain = {'x': [0, 1], 'y': [0, 1]},
        title = {'text': "Freshness Risk", 'font': {'size': 18}},
        gauge = {
            'axis': {'range': [None, 100], 'tickwidth': 1, 'tickcolor': "white"},
            'bar': {'color': "#EF4444" if risk_score > 70 else "#FF4B2B" if risk_score > 30 else "#10B981"},
            'bgcolor': "#161b22",
            'borderwidth': 2,
            'bordercolor': "#30363d",
            'steps': [
                {'range': [0, 30], 'color': '#064e3b'},
                {'range': [30, 70], 'color': '#7c2d12'},
                {'range': [70, 100], 'color': '#7f1d1d'}],
        }
    ))
    fig.update_layout(height=250, margin=dict(l=20, r=20, t=50, b=20), paper_bgcolor='rgba(0,0,0,0)', font={'color': "white"})
    return fig

def main():
    st.header("🛡️ AI-Enhanced Lineage & RCA Dashboard")
    st.markdown("---")

    # 1. Load Data
    impact_data = load_json_data("impact_analysis.json")
    remediation_data = load_json_data("remediation_plan.json")

    if not impact_data:
        st.warning("No impact analysis data found. Please run the discovery engine first.")
        return

    # Create dataframes for easier filtering
    df_impact = pd.DataFrame(impact_data)
    df_remed = pd.DataFrame(remediation_data)

    # 2. Sidebar Filters
    st.sidebar.header("🔍 Filters")
    
    # Filter: Domain
    all_domains = sorted(df_impact['domain'].unique().tolist())
    selected_domain = st.sidebar.multiselect("Domain", all_domains, default=all_domains)

    # Filter: Status
    all_statuses = sorted(df_impact['status'].unique().tolist())
    selected_status = st.sidebar.multiselect("Status", all_statuses, default=all_statuses)

    # Filter: Failure Bucket
    all_buckets = sorted(df_impact['failure_bucket'].unique().tolist())
    selected_bucket = st.sidebar.multiselect("Failure Bucket", all_buckets, default=all_buckets)

    # Filter: Table Search
    search_query = st.sidebar.text_input("Search Table Name", "")

    # Apply Filters
    filtered_df = df_impact[
        (df_impact['domain'].isin(selected_domain)) &
        (df_impact['status'].isin(selected_status)) &
        (df_impact['failure_bucket'].isin(selected_bucket))
    ]
    if search_query:
        filtered_df = filtered_df[filtered_df['table_name'].str.contains(search_query, case=False)]

    # 3. Main Area - Metrics Row
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Impacted Tables", len(filtered_df))
    col2.metric("Critical Risks", len(filtered_df[filtered_df['freshness_risk'] >= 100]))
    col3.metric("Discovery window", "48h")
    col4.metric("Active Remediations", len(df_remed))

    # 4. Lineage Graph Section
    st.markdown("### 🗺️ Impact Lineage Explorer")
    with st.expander("Show Lineage Graph Controls", expanded=True):
        col_g1, col_g2 = st.columns([3, 1])
        
        with col_g2:
            st.info("Click a node to view detailed RCA & Remediation below.")
            toggle_reports = st.toggle("Show Downstream Reports", value=False)

        # Build Graph
        nodes = []
        edges = []
        node_ids = set()

        # Add nodes from filtered impact items
        for _, row in filtered_df.iterrows():
            tbl = row['table_name']
            if tbl not in node_ids:
                status = row['status']
                color = COLOR_PALETTE.get(status, COLOR_PALETTE["NEUTRAL"])
                nodes.append(Node(id=tbl, label=tbl.split('.')[-1], size=20, color=color, title=f"Status: {status}\nRisk: {row['freshness_risk']}%"))
                node_ids.add(tbl)

            # Add downstream edges
            for downstream in row.get('downstream_tables', []):
                if downstream not in node_ids:
                    # Check if downstream is also in the impact dataset to get its status
                    ds_meta = df_impact[df_impact['table_name'] == downstream]
                    ds_status = ds_meta['status'].iloc[0] if not ds_meta.empty else "HEALTHY"
                    ds_color = COLOR_PALETTE.get(ds_status, COLOR_PALETTE["HEALTHY"])
                    nodes.append(Node(id=downstream, label=downstream.split('.')[-1], size=15, color=ds_color))
                    node_ids.add(downstream)
                
                edges.append(Edge(source=tbl, target=downstream, label="IMPACTS"))

            # Add report edges if toggled
            if toggle_reports:
                for report in row.get('impacted_reports', []):
                    rep_id = f"report::{report['report_name']}"
                    if rep_id not in node_ids:
                        nodes.append(Node(id=rep_id, label=report['report_name'], size=15, color="#d2a8ff", shape="diamond"))
                        node_ids.add(rep_id)
                    edges.append(Edge(source=tbl, target=rep_id, label="REFRESHES"))

        config = Config(width=1200, height=500, directed=True, physics=True, hierarchical=False)
        selected_node = agraph(nodes=nodes, edges=edges, config=config)

    # 5. Detail Selection
    active_table = None
    if selected_node:
        # Check if selected node is a report
        if str(selected_node).startswith("report::"):
            st.write(f"Report Selected: **{selected_node.replace('report::', '')}**")
        else:
            active_table = selected_node
    elif not filtered_df.empty:
        active_table = filtered_df.iloc[0]['table_name']

    # 6. RCA & Remediation Sections
    if active_table:
        tab_rca, tab_remed = st.tabs(["🔎 Root Cause Analysis", "🛠️ Remediation Plan"])
        
        table_meta = df_impact[df_impact['table_name'] == active_table]
        
        with tab_rca:
            if not table_meta.empty:
                row = table_meta.iloc[0]
                c1, c2 = st.columns([2, 1])
                
                with c1:
                    st.markdown(f"#### Table: `{active_table}`")
                    st.markdown(f"""
                    <div class="card">
                        <p><b>Status:</b> <span style="color:{COLOR_PALETTE.get(row['status'])}">{row['status']}</span></p>
                        <p><b>Pipeline:</b> {row['pipeline']}</p>
                        <p><b>Activity:</b> {row['activity']}</p>
                        <p><b>Last Successful Write:</b> {row['last_write']}</p>
                        <p><b>Failure Bucket:</b> {row['failure_bucket']}</p>
                        <hr style="border-color:#30363d">
                        <p><b>AI Summary:</b><br>{row['rca_summary']}</p>
                    </div>
                    """, unsafe_allow_html=True)
                
                with c2:
                    st.plotly_chart(render_freshness_gauge(row['freshness_risk']), use_container_width=True, key=f"gauge_{active_table}")
            else:
                st.info("Select an impacted table from the graph to view RCA details.")

        with tab_remed:
            remed_item = df_remed[df_remed['table_name'] == active_table]
            if not remed_item.empty:
                item = remed_item.iloc[0]
                st.markdown(f"#### Proposed Fix for `{item['failure_bucket']}`")
                st.info(item['proposed_fix'])
                
                pr_stub = item.get('pr_stub', {})
                if 'sql' in pr_stub:
                    st.markdown("##### 🛠️ SQL Remediation Script")
                    st.code(pr_stub['sql'], language='sql')
                elif 'adf_json' in pr_stub:
                    st.markdown("##### 🛠️ ADF Configuration Patch")
                    st.code(json.dumps(pr_stub['adf_json'], indent=2), language='json')
                elif 'manual_action' in pr_stub:
                    st.markdown("##### 📋 Manual Instructions")
                    st.warning(pr_stub['manual_action'])
            else:
                st.success("No automated remediation required or table is currently Healthy.")

    # 7. Inventory Table
    st.markdown("### 📋 Full Table Inventory")
    st.dataframe(filtered_df[['table_name', 'status', 'freshness_risk', 'failure_bucket', 'pipeline']], use_container_width=True)
    
    # Download Button
    csv = filtered_df.to_csv(index=False).encode('utf-8')
    st.download_button(
        "Download Filtered Report (CSV)",
        csv,
        "lineage_impact_report.csv",
        "text/csv",
        key='download-csv'
    )

if __name__ == "__main__":
    main()
