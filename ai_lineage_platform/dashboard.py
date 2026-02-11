import streamlit as st
import pandas as pd
from streamlit_agraph import agraph, Node, Edge, Config
from core.state_manager import load_state
import json
from datetime import datetime

# Page Configuration
st.set_page_config(page_title="AI Lineage & SLA Control Plane", layout="wide", initial_sidebar_state="expanded")

# Custom CSS for Premium Look
st.markdown("""
<style>
    .main {
        background-color: #0e1117;
    }
    .stMetric {
        background-color: #161b22;
        padding: 15px;
        border-radius: 10px;
        border: 1px solid #30363d;
    }
    h1, h2, h3 {
        color: #58a6ff;
    }
</style>
""", unsafe_allow_html=True)

def main():
    st.title("🛡️ AI-Impact-Analyser: SLA Control Plane")
    st.markdown("---")

    # Load Data
    state = load_state()
    graph_data = state.get("graph", {"nodes": [], "edges": []})
    sla_report = state.get("sla_report", [])
    last_updated = state.get("last_updated", "Unknown")

    # Sidebar
    st.sidebar.header("Settings")
    st.sidebar.info(f"Last Discovery Sync: {last_updated}")
    if st.sidebar.button("Force Discovery Refresh"):
        st.sidebar.warning("Feature coming soon: Triggering main.py...")

    # Step 1: KPIs
    if sla_report:
        df = pd.DataFrame(sla_report)
        total_tables = len(df)
        healthy = len(df[df['Status'] == 'Healthy'])
        at_risk = len(df[df['Status'] == 'At-Risk'])

        cols = st.columns(3)
        cols[0].metric("Total UC Tables", total_tables)
        cols[1].metric("Healthy (In SLA)", healthy)
        cols[2].metric("At-Risk", at_risk, delta=at_risk, delta_color="inverse")

    st.markdown("### 🗺️ End-to-End Enterprise Lineage")
    
    # Step 2: Lineage Graph Visualization
    tab1, tab2 = st.tabs(["📊 Dependency Graph", "📋 Freshness Inventory"])
    
    # Create SLA Status Lookup
    sla_lookup = {r['Table']: r['Status'] for r in sla_report} if sla_report else {}

    with tab1:
        if graph_data["nodes"]:
            nodes = []
            for n in graph_data["nodes"]:
                # Default Colors
                color = "#58a6ff" # Default Blue
                
                # Status-based Coloring for UC Tables
                if n['type'] == 'UC_TABLE':
                    status = sla_lookup.get(n['label'], "Healthy")
                    color = "#f85149" if status == "At-Risk" else "#3fb950" # Red vs Green
                elif n['type'] == 'ADF_ACTIVITY': 
                    color = "#ff7b72" # Salmon
                elif n['type'] == 'DATABRICKS_NOTEBOOK':
                    color = "#a2d2fb" # Light Blue
                elif n['type'] == 'POWER_BI_REPORT': 
                    color = "#d2a8ff" # purple
                
                nodes.append(Node(id=n['id'], label=n['label'], size=15, color=color))

            edges = []
            for e in graph_data["edges"]:
                edges.append(Edge(source=e['source_id'], target=e['target_id'], label=e['type']))

            config = Config(width=1200, height=600, directed=True, nodeHighlightBehavior=True, highlightColor="#F7A7A6", staticGraph=False, visualization="force")
            
            agraph(nodes=nodes, edges=edges, config=config)
        else:
            st.warning("No lineage nodes discovered in the latest run.")

    with tab2:
        if sla_report:
            st.markdown("#### Table Freshness & SLA Risk Details")
            search = st.text_input("Filter by Table Name", "")
            
            df_display = pd.DataFrame(sla_report)
            if search:
                df_display = df_display[df_display['Table'].str.contains(search, case=False)]
            
            # Apply color highlights to status
            def color_status(val):
                color = 'red' if val == 'At-Risk' else 'green'
                return f'color: {color}'

            st.dataframe(df_display.style.applymap(color_status, subset=['Status']), use_container_width=True)
        else:
            st.warning("SLA report data is missing. Run main.py to populate.")

if __name__ == "__main__":
    main()
