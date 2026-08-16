"""Streamlit conversational chat UI for the Flight Data Lakehouse AI platform.

Run with:
    streamlit run ai/streamlit_app.py

This module is a READ-ONLY consumer. It never touches Bronze/Silver/Gold data.
"""

from __future__ import annotations

import json
import math
import sys
from dataclasses import asdict
from pathlib import Path

# Ensure project root is on sys.path so `ai.*` imports work.
_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

import streamlit as st
import pandas as pd

from ai.agents.supervisor_graph import SupervisorGraph
from ai.config.ai_settings import get_ai_settings
from ai.tools.duckdb_sql_tool import DuckDBSQLTool, validate_read_only_sql


# ── Page config ──────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Flight Lakehouse AI",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS for premium look ──────────────────────────────────────────────

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

/* Global */
html, body, [class*="css"] {
    font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif !important;
}

/* Sidebar */
section[data-testid="stSidebar"] {
    background: linear-gradient(180deg, #0c1424 0%, #162037 100%);
}
section[data-testid="stSidebar"] * {
    color: #e0e7f1 !important;
}
section[data-testid="stSidebar"] hr {
    border-color: rgba(255, 255, 255, 0.08) !important;
}

/* Chat messages */
.stChatMessage {
    border-radius: 12px !important;
    border: 1px solid #e5e9f0 !important;
    padding: 16px !important;
    margin-bottom: 12px !important;
    box-shadow: 0 1px 3px rgba(0,0,0,0.04) !important;
}

/* Metric cards */
div[data-testid="stMetric"] {
    background: linear-gradient(135deg, #f8faff 0%, #ffffff 100%);
    border: 1px solid #e2e8f0;
    border-radius: 12px;
    padding: 16px;
    box-shadow: 0 1px 3px rgba(0,0,0,0.06);
}

/* Expander */
details {
    border: 1px solid #e2e8f0 !important;
    border-radius: 10px !important;
    padding: 8px !important;
}

/* Agent badge styling */
.agent-badge {
    display: inline-block;
    padding: 4px 12px;
    border-radius: 20px;
    font-size: 12px;
    font-weight: 600;
    letter-spacing: 0.02em;
}
.badge-high { background: #dcfce7; color: #166534; }
.badge-medium { background: #fef3c7; color: #92400e; }
.badge-low { background: #fee2e2; color: #991b1b; }
.badge-agent { background: #ede9fe; color: #5b21b6; }
.badge-intent { background: #e0f2fe; color: #075985; }
.badge-demo { background: #fff7ed; color: #9a3412; }

/* Buttons */
.stButton>button {
    border-radius: 8px !important;
    font-weight: 600 !important;
    transition: all 0.2s ease !important;
}
.stButton>button:hover {
    transform: translateY(-1px) !important;
    box-shadow: 0 4px 12px rgba(0,0,0,0.12) !important;
}

/* Tabs */
.stTabs [data-baseweb="tab-list"] {
    gap: 4px;
}
.stTabs [data-baseweb="tab"] {
    border-radius: 8px 8px 0 0;
    padding: 8px 16px;
    font-weight: 600;
}
</style>
""", unsafe_allow_html=True)


# ── Cached singletons ────────────────────────────────────────────────────────

@st.cache_resource
def _get_supervisor() -> SupervisorGraph:
    return SupervisorGraph()


@st.cache_resource
def _get_settings():
    return get_ai_settings()


# ── Helper functions ──────────────────────────────────────────────────────────

def _json_safe(value):
    """Replace NaN / Infinity with None for JSON serialization."""
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


def _confidence_badge(conf: str) -> str:
    cls = {"high": "badge-high", "medium": "badge-medium", "low": "badge-low"}.get(conf, "badge-low")
    return f'<span class="agent-badge {cls}">Confidence: {conf}</span>'


def _render_badges(state_dict: dict) -> str:
    parts = []
    if state_dict.get("selected_agent"):
        name = state_dict["selected_agent"].replace("_", " ").title()
        parts.append(f'<span class="agent-badge badge-agent">🤖 {name}</span>')
    if state_dict.get("intent"):
        parts.append(f'<span class="agent-badge badge-intent">🎯 {state_dict["intent"]}</span>')
    if state_dict.get("confidence"):
        parts.append(_confidence_badge(state_dict["confidence"]))
    sql_result = state_dict.get("sql_result", {})
    if sql_result.get("demo_mode"):
        parts.append('<span class="agent-badge badge-demo">📋 Demo Mode</span>')
    if sql_result.get("row_count"):
        parts.append(f'<span class="agent-badge badge-intent">📊 {sql_result["row_count"]} rows</span>')
    if sql_result.get("execution_time_ms"):
        parts.append(f'<span class="agent-badge badge-high">⚡ {sql_result["execution_time_ms"]}ms</span>')
    return " ".join(parts)


# ── Sidebar ──────────────────────────────────────────────────────────────────

with st.sidebar:
    st.markdown("## ✈️ Flight Lakehouse AI")
    st.markdown(
        '<p style="font-size:13px; color:#94a3b8; margin-top:-8px;">'
        "Agentic intelligence over your Bronze → Silver → Gold lakehouse</p>",
        unsafe_allow_html=True,
    )
    st.divider()

    # Runtime status
    settings = _get_settings()
    st.markdown("### ⚙️ Runtime")
    st.markdown(
        f'<div style="display:grid; grid-template-columns:1fr 1fr; gap:8px; margin-bottom:8px;">'
        f'<div style="background:rgba(255,255,255,0.06); border:1px solid rgba(255,255,255,0.1); '
        f'border-radius:10px; padding:10px 12px;">'
        f'<div style="font-size:11px; color:#8b9ab5; text-transform:uppercase; letter-spacing:0.05em;">Provider</div>'
        f'<div style="font-size:16px; font-weight:700; margin-top:4px; color:#e0e7f1;">{settings.ai_provider.upper()}</div>'
        f'</div>'
        f'<div style="background:rgba(255,255,255,0.06); border:1px solid rgba(255,255,255,0.1); '
        f'border-radius:10px; padding:10px 12px;">'
        f'<div style="font-size:11px; color:#8b9ab5; text-transform:uppercase; letter-spacing:0.05em;">Model</div>'
        f'<div style="font-size:16px; font-weight:700; margin-top:4px; color:#e0e7f1;">{settings.llm_model}</div>'
        f'</div>'
        f'</div>',
        unsafe_allow_html=True,
    )

    # Quick agent status
    st.markdown("### 🤖 Agents")
    agents = [
        ("🏗️", "Architecture"),
        ("✈️", "Aviation Domain"),
        ("📊", "SQL Analytics"),
        ("🔍", "Data Quality"),
        ("🔧", "Pipeline Ops"),
        ("⚠️", "Anomaly"),
        ("📅", "Backfill"),
        ("📋", "Executive"),
    ]
    for icon, name in agents:
        st.markdown(
            f'<div style="padding:6px 10px; margin:3px 0; border:1px solid rgba(255,255,255,0.08); '
            f'border-radius:8px; font-size:13px; display:flex; align-items:center; gap:8px;">'
            f'<span>{icon}</span><span>{name}</span>'
            f'<span style="margin-left:auto; width:8px; height:8px; border-radius:50%; background:#34d399;"></span>'
            f"</div>",
            unsafe_allow_html=True,
        )

    st.divider()

    # Example prompts
    st.markdown("### 💡 Try These")
    example_prompts = [
        "Which airports had highest activity?",
        "Explain the Bronze Silver Gold architecture",
        "Which countries had highest flight visits?",
        "Show top routes by flight count",
        "Why did records go to rejects?",
        "Why did the pipeline fail?",
        "Are there unusual drops in flight counts?",
        "Plan a backfill from 2026-05-01 to 2026-05-02",
        "Give me an executive summary",
        "Which airports had lowest activity?",
    ]
    for prompt in example_prompts:
        if st.button(prompt, key=f"ex_{hash(prompt)}", use_container_width=True):
            st.session_state["prefill"] = prompt

    st.divider()
    st.markdown(
        '<p style="font-size:11px; color:#64748b; text-align:center;">'
        "Read-only · Never writes to Bronze/Silver/Gold</p>",
        unsafe_allow_html=True,
    )


# ── Main content ─────────────────────────────────────────────────────────────

st.markdown(
    '<h1 style="margin-bottom:4px;">✈️ Flight Lakehouse AI Assistant</h1>'
    '<p style="color:#64748b; margin-top:0;">Ask anything about flights, airports, routes, '
    "pipeline health, data quality, or anomalies</p>",
    unsafe_allow_html=True,
)

# Initialize chat history
if "messages" not in st.session_state:
    st.session_state.messages = []

# Display chat history
for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        if msg["role"] == "assistant":
            # Render badges
            if msg.get("badges"):
                st.markdown(msg["badges"], unsafe_allow_html=True)
            # Render answer text
            st.markdown(msg["content"])
            # Render data table if present
            if msg.get("dataframe") is not None:
                st.dataframe(msg["dataframe"], use_container_width=True)
            # Render SQL
            if msg.get("sql"):
                with st.expander("🔍 SQL Query", expanded=False):
                    st.code(msg["sql"], language="sql")
            # Render anomalies
            if msg.get("anomalies"):
                with st.expander(f"⚠️ Anomaly Findings ({len(msg['anomalies'])})", expanded=False):
                    st.dataframe(pd.DataFrame(msg["anomalies"]), use_container_width=True)
            # Render trace
            if msg.get("trace"):
                with st.expander("🔬 Agent Trace", expanded=False):
                    st.json(msg["trace"])
        else:
            st.markdown(msg["content"])

# Handle prefill from sidebar
prefill = st.session_state.pop("prefill", None)

# Chat input
user_input = st.chat_input("Ask about flights, airports, routes, quality, ops...")

# Use prefill if set, otherwise use chat input
query = prefill or user_input

if query:
    # Add user message
    st.session_state.messages.append({"role": "user", "content": query})
    with st.chat_message("user"):
        st.markdown(query)

    # Run agent
    with st.chat_message("assistant"):
        with st.spinner("Running supervisor agent..."):
            supervisor = _get_supervisor()
            state = supervisor.run(query)
            state_dict = _json_safe(asdict(state))

        # Badges
        badges_html = _render_badges(state_dict)
        st.markdown(badges_html, unsafe_allow_html=True)

        # Answer
        answer = state_dict.get("final_answer", "No answer returned.")
        st.markdown(answer)

        # Data table
        sql_result = state_dict.get("sql_result", {})
        rows = sql_result.get("rows", [])
        df = None
        if rows:
            df = pd.DataFrame(rows)
            st.dataframe(df, use_container_width=True)

        # SQL
        generated_sql = state_dict.get("generated_sql", "")
        if generated_sql:
            with st.expander("🔍 SQL Query", expanded=False):
                st.code(generated_sql, language="sql")

        # Anomalies
        anomalies = state_dict.get("anomaly_findings", [])
        if anomalies:
            with st.expander(f"⚠️ Anomaly Findings ({len(anomalies)})", expanded=False):
                st.dataframe(pd.DataFrame(anomalies), use_container_width=True)

        # DQ findings
        dq = state_dict.get("dq_findings", {})
        if dq:
            with st.expander("📋 Data Quality Findings", expanded=False):
                st.json(dq)

        # Ops findings
        ops = state_dict.get("ops_findings", {})
        if ops:
            with st.expander("🔧 Pipeline Operations", expanded=False):
                st.json(ops)

        # Backfill plan
        backfill = state_dict.get("backfill_plan", {})
        if backfill:
            with st.expander("📅 Backfill Plan", expanded=False):
                st.json(backfill)

        # Citations
        citations = state_dict.get("citations", [])
        if citations:
            with st.expander(f"📚 Citations ({len(citations)})", expanded=False):
                for c in citations:
                    st.markdown(f"- **{c.get('source_file', 'unknown')}** — {c.get('note', '')}")

        # Full trace
        trace = state_dict.get("trace_steps", [])
        if trace:
            with st.expander("🔬 Agent Trace", expanded=False):
                st.json(trace)

        # Store message with metadata for re-render
        st.session_state.messages.append({
            "role": "assistant",
            "content": answer,
            "badges": badges_html,
            "dataframe": df,
            "sql": generated_sql,
            "anomalies": anomalies if anomalies else None,
            "trace": trace if trace else None,
        })

    st.rerun()
