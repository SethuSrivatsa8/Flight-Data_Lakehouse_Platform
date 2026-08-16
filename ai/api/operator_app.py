"""Polished operator console for the aviation AI platform.

This app intentionally runs separately from ``ai.api.app``. Keep the existing
port 8008 app as a developer/API test surface and serve this console on a new
port for demos and interactive exploration.
"""

from __future__ import annotations

from pathlib import Path
import math
from urllib.error import URLError
from urllib.request import urlopen

from ai.agents.supervisor_graph import run_supervisor
from ai.config.ai_settings import get_ai_settings
from ai.tools.audit_log_tool import AuditLogTool
from ai.tools.duckdb_sql_tool import validate_read_only_sql
from ai.tools.duckdb_sql_tool import DuckDBSQLTool
from ai.vectorstore.ingest_docs import index_documents
from ai.vectorstore.ingest_lakehouse_metadata import index_lakehouse_metadata

try:
    from fastapi import FastAPI, HTTPException
    from fastapi.responses import HTMLResponse
    from pydantic import BaseModel
except Exception:  # pragma: no cover
    FastAPI = None  # type: ignore
    BaseModel = object  # type: ignore


class AskRequest(BaseModel):
    query: str


def create_app():
    if FastAPI is None:
        raise RuntimeError("fastapi is not installed. Run `pip install -r requirements.txt`.")

    app = FastAPI(title="Flight Lakehouse AI Operator Console", version="0.2.0")

    @app.get("/", response_class=HTMLResponse)
    def home():
        return HTML

    @app.get("/api/status")
    def status():
        return runtime_status()

    @app.get("/api/examples")
    def examples():
        return {
            "architecture": [
                "Explain the Bronze Silver Gold architecture with citations",
                "How does Silver handle rejects, SCD1, and SCD2 history?",
            ],
            "analytics": [
                "Which countries had highest flight visits?",
                "Which airports had highest activity?",
                "Which airports had lowest activity?",
                "Which routes dominate the Gold marts?",
                "Show busiest hourly patterns",
            ],
            "quality_ops": [
                "Summarize data quality rejects and null rules",
                "Why did the pipeline fail and what should I rerun?",
                "Plan a backfill from 2026-05-01 to 2026-05-02",
            ],
            "investigation": [
                "Investigate unusual drops in daily flight counts",
                "Give me an executive summary of lakehouse health and aviation activity",
            ],
        }

    @app.get("/api/overview")
    def overview():
        return _json_safe(build_overview())

    @app.post("/api/ask")
    def ask(req: AskRequest):
        if not req.query.strip():
            raise HTTPException(status_code=400, detail="query is required")
        return _json_safe(run_supervisor(req.query))

    @app.post("/api/index/docs")
    def index_docs():
        return index_documents(".")

    @app.post("/api/index/lakehouse")
    def index_lakehouse():
        return index_lakehouse_metadata(".")

    @app.post("/api/test-suite")
    def test_suite():
        checks = []
        health = runtime_status()
        checks.append(_check("API responds", True, "Operator API returned runtime status."))
        checks.append(_check("LangGraph workflow", health["langgraph_runtime"], "Supervisor uses LangGraph when installed."))
        checks.append(_check("SQL blocks destructive commands", _sql_guard_ok(), "DROP TABLE is rejected before execution."))
        checks.append(_check("Agent trace enabled", health["settings"]["agent_tracing"], "Runs write JSON traces under logs/ai_agent_traces."))
        rag = _json_safe(run_supervisor("Explain the Bronze Silver Gold architecture"))
        checks.append(_check("RAG/domain answer", bool(rag.get("final_answer")), rag.get("selected_agent") or "domain"))
        sql = _json_safe(run_supervisor("Which airports had highest activity?"))
        checks.append(_check("SQL analytics answer", bool(sql.get("sql_result", {}).get("rows")), sql.get("selected_agent") or "sql"))
        dq = _json_safe(run_supervisor("Summarize data quality rejects"))
        checks.append(_check("DQ agent answer", bool(dq.get("dq_findings")), dq.get("selected_agent") or "dq"))
        anomaly = _json_safe(run_supervisor("Investigate unusual drops in daily flight counts"))
        checks.append(_check("Anomaly agent answer", "anomaly" in (anomaly.get("selected_agent") or ""), anomaly.get("selected_agent") or "anomaly"))
        passed = sum(1 for item in checks if item["passed"])
        return {"passed": passed, "total": len(checks), "checks": checks}

    @app.get("/api/traces/{trace_id}")
    def trace(trace_id: str):
        path = Path("logs") / "ai_agent_traces" / f"{trace_id}.json"
        if not path.exists():
            raise HTTPException(status_code=404, detail="Trace not found")
        return path.read_text(encoding="utf-8")

    @app.get("/api/reports/latest")
    def latest_report():
        reports = sorted(Path("reports").glob("*.md"), key=lambda path: path.stat().st_mtime, reverse=True)
        if not reports:
            raise HTTPException(status_code=404, detail="No markdown reports found")
        return {"path": str(reports[0]), "content": reports[0].read_text(encoding="utf-8", errors="ignore")}

    return app


def runtime_status() -> dict:
    settings = get_ai_settings()
    return {
        "status": "ok",
        "langgraph_runtime": _langgraph_available(),
        "qdrant_available": _url_ok(settings.qdrant_url.rstrip("/") + "/collections", timeout=1),
        "ollama_available": _url_ok(settings.ollama_base_url.rstrip("/") + "/api/tags", timeout=1),
        "minio_available": _url_ok(settings.minio_endpoint.rstrip("/") + "/minio/health/live", timeout=1),
        "vector_cache": Path(".ai_vector_cache").exists(),
        "trace_dir": str(Path("logs") / "ai_agent_traces"),
        "settings": {
            "provider": settings.ai_provider,
            "model": settings.llm_model,
            "embedding_provider": settings.embedding_provider,
            "vector_mode": settings.ai_vector_mode,
            "qdrant_url": settings.qdrant_url,
            "sql_execution": settings.ai_enable_sql_execution,
            "max_sql_rows": settings.ai_max_sql_rows,
            "agent_tracing": settings.ai_enable_agent_tracing,
            "demo_fallback": settings.ai_demo_fallback,
        },
        "agents": [
            "aviation_domain_agent",
            "lakehouse_sql_agent",
            "data_quality_agent",
            "pipeline_ops_agent",
            "anomaly_investigation_agent",
            "backfill_planning_agent",
            "executive_summary_agent",
        ],
        "api_endpoints": [
            "POST /api/ask",
            "POST /api/index/docs",
            "POST /api/index/lakehouse",
            "POST /api/test-suite",
            "GET /api/traces/{trace_id}",
            "GET /api/reports/latest",
        ],
    }


def build_overview() -> dict:
    sql_tool = DuckDBSQLTool()
    gold = sql_tool.default_gold_table_paths()
    silver = sql_tool.default_silver_table_paths()
    country_sql = (
        "SELECT origin_country, COUNT(*) AS observation_count, COUNT(DISTINCT icao24) AS unique_aircraft "
        f"FROM delta_scan('{silver['state_vectors']}') "
        "WHERE origin_country IS NOT NULL AND LENGTH(TRIM(origin_country)) > 0 "
        "GROUP BY origin_country ORDER BY observation_count DESC LIMIT 10"
    )
    airport_sql = (
        "SELECT airport, total_movements, total_arrivals, total_departures, airport_rank "
        f"FROM delta_scan('{gold['mart_airport_performance']}') ORDER BY total_movements DESC LIMIT 10"
    )
    daily_sql = (
        "SELECT flight_date, total_movements, total_arrivals, total_departures, dod_movements_change_pct "
        f"FROM delta_scan('{gold['mart_daily_operations']}') ORDER BY ABS(dod_movements_change_pct) DESC LIMIT 8"
    )
    country = sql_tool.execute(country_sql)
    airport = sql_tool.execute(airport_sql)
    daily = sql_tool.execute(daily_sql)
    audit = AuditLogTool(".").summarize_local_logs()
    return {
        "summary": {
            "country_rows": country.row_count,
            "airport_rows": airport.row_count,
            "daily_anomaly_rows": daily.row_count,
            "audit_records": audit.get("total_records", 0),
        },
        "country_activity": country.__dict__,
        "airport_activity": airport.__dict__,
        "daily_activity_changes": daily.__dict__,
        "ops_health": audit,
    }


def _langgraph_available() -> bool:
    try:
        import langgraph  # noqa: F401

        return True
    except Exception:
        return False


def _url_ok(url: str, timeout: float) -> bool:
    try:
        with urlopen(url, timeout=timeout) as response:
            return 200 <= response.status < 500
    except (URLError, TimeoutError, OSError):
        return False
    except Exception:
        return False


def _sql_guard_ok() -> bool:
    try:
        validate_read_only_sql("DROP TABLE mart_airport_performance")
    except Exception:
        return True
    return False


def _check(name: str, passed: bool, detail: str) -> dict:
    return {"name": name, "passed": bool(passed), "detail": detail}


def _json_safe(value):
    """Replace NaN/Infinity values that can appear in pandas/DuckDB results."""
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, tuple):
        return [_json_safe(item) for item in value]
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


HTML = r"""
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Flight Lakehouse AI Operator Console</title>
  <style>
    :root {
      --bg: #eef2f7;
      --surface: #ffffff;
      --ink: #142033;
      --muted: #627084;
      --line: #d5dde9;
      --primary: #1455d9;
      --primary-soft: #e9f0ff;
      --good: #0f7a4f;
      --warn: #a86100;
      --bad: #ba1a1a;
      --nav: #0c1424;
      --panel: #f8fafc;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      font-family: "Segoe UI", Arial, sans-serif;
      color: var(--ink);
      background: var(--bg);
    }
    .shell {
      min-height: 100vh;
      display: grid;
      grid-template-columns: 280px minmax(0, 1fr);
    }
    aside {
      background: var(--nav);
      color: #ffffff;
      padding: 22px 18px;
      display: flex;
      flex-direction: column;
      gap: 22px;
    }
    .brand h1 { margin: 0; font-size: 22px; line-height: 1.15; letter-spacing: 0; }
    .brand p { margin: 8px 0 0; color: #b8c4d8; font-size: 13px; line-height: 1.4; }
    .nav-block h2 { margin: 0 0 10px; color: #b8c4d8; font-size: 12px; text-transform: uppercase; letter-spacing: .08em; }
    .agent-list { display: grid; gap: 8px; }
    .agent-pill {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 9px 10px;
      border: 1px solid rgba(255,255,255,.12);
      border-radius: 8px;
      color: #e7edf8;
      font-size: 13px;
      background: rgba(255,255,255,.04);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: #34d399; flex: 0 0 auto; }
    main { min-width: 0; display: flex; flex-direction: column; }
    .topbar {
      background: #ffffff;
      border-bottom: 1px solid var(--line);
      padding: 16px 22px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      flex-wrap: wrap;
    }
    .topbar h2 { margin: 0; font-size: 20px; }
    .actions { display: flex; flex-wrap: wrap; gap: 8px; }
    button, a.button {
      border: 1px solid var(--primary);
      background: var(--primary);
      color: #ffffff;
      border-radius: 7px;
      padding: 9px 12px;
      font-weight: 700;
      cursor: pointer;
      text-decoration: none;
      font-size: 13px;
    }
    button.secondary, a.button.secondary { background: #ffffff; color: var(--primary); }
    button.neutral { background: #ffffff; color: var(--ink); border-color: #aeb8c7; }
    .content { padding: 20px; display: grid; gap: 16px; }
    .status-grid { display: grid; grid-template-columns: repeat(5, minmax(150px, 1fr)); gap: 12px; }
    .card {
      background: var(--surface);
      border: 1px solid var(--line);
      border-radius: 8px;
      box-shadow: 0 1px 2px rgba(20, 32, 51, .05);
    }
    .metric { padding: 13px; }
    .metric label { display: block; color: var(--muted); font-size: 12px; }
    .metric strong { display: block; margin-top: 5px; font-size: 18px; }
    .badge {
      display: inline-flex;
      align-items: center;
      min-height: 22px;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      background: var(--primary-soft);
      color: var(--primary);
    }
    .badge.good { background: #dbf7ea; color: var(--good); }
    .badge.warn { background: #fff0cc; color: var(--warn); }
    .badge.bad { background: #ffe1e1; color: var(--bad); }
    .workbench { display: grid; grid-template-columns: minmax(340px, 430px) minmax(0, 1fr); gap: 16px; align-items: start; }
    .section { padding: 16px; }
    .section h3 { margin: 0 0 8px; font-size: 17px; }
    .muted { color: var(--muted); font-size: 13px; line-height: 1.45; }
    textarea {
      width: 100%;
      min-height: 140px;
      resize: vertical;
      border: 1px solid #bdc8d8;
      border-radius: 8px;
      padding: 11px;
      font-family: Consolas, "Courier New", monospace;
      font-size: 13px;
      color: var(--ink);
      background: #ffffff;
    }
    .prompt-grid { display: flex; flex-wrap: wrap; gap: 8px; margin: 12px 0; }
    .prompt-chip {
      border: 1px solid #bdd0f7;
      color: #1346b8;
      background: #f6f9ff;
      border-radius: 999px;
      padding: 7px 10px;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
    }
    .answer { padding: 18px; }
    .answer h3 { margin-top: 0; }
    .answer-text {
      white-space: pre-wrap;
      font-size: 15px;
      line-height: 1.6;
      background: #ffffff;
    }
    .result-meta { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 12px; }
    .data-grid { display: grid; grid-template-columns: minmax(0, 1fr) 320px; gap: 14px; margin-top: 14px; }
    .table-wrap { max-height: 340px; overflow: auto; border: 1px solid var(--line); border-radius: 8px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; background: #ffffff; }
    th, td { padding: 8px 9px; border-bottom: 1px solid #e8edf5; text-align: left; white-space: nowrap; }
    th { background: var(--panel); position: sticky; top: 0; z-index: 1; }
    .chart { border: 1px solid var(--line); border-radius: 8px; padding: 12px; background: var(--panel); }
    .bar-row { display: grid; grid-template-columns: 70px minmax(0, 1fr) 70px; gap: 8px; align-items: center; margin: 8px 0; font-size: 12px; }
    .bar-track { height: 12px; background: #dbe5f4; border-radius: 999px; overflow: hidden; }
    .bar-fill { height: 100%; background: var(--primary); border-radius: 999px; min-width: 2px; }
    .evidence { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 10px; margin-top: 14px; }
    .evidence-card { padding: 11px; background: var(--panel); border: 1px solid var(--line); border-radius: 8px; }
    .trace-list { display: grid; gap: 8px; margin-top: 10px; }
    .trace-step { padding: 10px; border: 1px solid var(--line); border-radius: 8px; background: #ffffff; font-size: 13px; }
    details { margin-top: 14px; border: 1px solid var(--line); border-radius: 8px; background: var(--panel); padding: 10px 12px; }
    summary { cursor: pointer; font-weight: 700; }
    pre { overflow: auto; max-height: 360px; padding: 12px; border-radius: 8px; background: #0b1220; color: #e8eef9; font-size: 12px; }
    .empty {
      padding: 24px;
      background: var(--panel);
      border: 1px dashed #bdc8d8;
      border-radius: 8px;
      color: var(--muted);
      text-align: center;
    }
    @media (max-width: 1100px) {
      .shell { grid-template-columns: 1fr; }
      aside { position: static; }
      .status-grid, .workbench, .data-grid { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <div class="shell">
    <aside>
      <div class="brand">
        <h1>Flight Lakehouse AI</h1>
        <p>Operator console for agentic aviation intelligence over the local Bronze, Silver, and Gold lakehouse.</p>
      </div>
      <div class="nav-block">
        <h2>Specialist Agents</h2>
        <div class="agent-list" id="agentList"></div>
      </div>
      <div class="nav-block">
        <h2>What Is Real Here</h2>
        <div class="muted" style="color:#b8c4d8;">
          Uses LangGraph routing, DuckDB read-only SQL, local RAG/vector cache, audit and DQ tools, anomaly detectors, and JSON traces. LLM generation is local only unless you start Ollama or configure a provider key.
        </div>
      </div>
    </aside>
    <main>
      <div class="topbar">
        <div>
          <h2>AI Operations Workbench</h2>
          <div class="muted">Ask natural questions. The console routes to the right agent and renders the evidence.</div>
        </div>
          <div class="actions">
            <a class="button secondary" href="/docs" target="_blank">API Docs</a>
            <button class="secondary" onclick="loadOverview()">Refresh Overview</button>
            <button class="secondary" onclick="indexDocs()">Index Docs</button>
            <button class="secondary" onclick="indexLakehouse()">Index Lakehouse</button>
            <button onclick="runSuite()">Run AI Test Suite</button>
        </div>
      </div>
      <div class="content">
        <div class="status-grid" id="statusGrid"></div>
        <div class="workbench">
          <div class="card section">
            <h3>Ask The Platform</h3>
            <div class="muted">Try your own wording. The buttons are examples, not the logic.</div>
            <div class="prompt-grid" id="promptGrid"></div>
            <textarea id="query">Which countries had highest flight visits?</textarea>
            <div style="margin-top:10px;">
              <button onclick="askAgent()">Run Supervisor Agent</button>
              <button class="neutral" onclick="clearOutput()">Clear</button>
            </div>
            <div id="notice" class="muted" style="margin-top:12px;"></div>
          </div>
            <div class="card answer" id="output">
            <div class="empty">Loading lakehouse intelligence overview...</div>
          </div>
        </div>
      </div>
    </main>
  </div>

  <script>
    const $ = (id) => document.getElementById(id);

    async function loadStatus() {
      const status = await fetchJson('/api/status');
      const metrics = [
        ['API', status.status, 'good'],
        ['LangGraph', status.langgraph_runtime ? 'active' : 'fallback', status.langgraph_runtime ? 'good' : 'warn'],
        ['Qdrant', status.qdrant_available ? 'online' : 'cache fallback', status.qdrant_available ? 'good' : 'warn'],
        ['Ollama/LLM', status.ollama_available ? 'online' : 'not running', status.ollama_available ? 'good' : 'warn'],
        ['MinIO/Gold', status.minio_available ? 'reachable' : 'unreachable', status.minio_available ? 'good' : 'warn']
      ];
      $('statusGrid').innerHTML = metrics.map(([label, value, klass]) => `
        <div class="card metric"><label>${escapeHtml(label)}</label><strong><span class="badge ${klass}">${escapeHtml(String(value))}</span></strong></div>
      `).join('');
      $('agentList').innerHTML = status.agents.map(a => `<div class="agent-pill"><span>${escapeHtml(cleanAgent(a))}</span><span class="dot"></span></div>`).join('');
      if (!status.ollama_available) {
        $('notice').innerHTML = 'LLM is not running. RAG, SQL, DQ, ops, anomaly, and traces still work locally; start Ollama for generative responses.';
      }
      loadExamples();
      loadOverview();
    }

    async function loadExamples() {
      const data = await fetchJson('/api/examples');
      const all = Object.values(data).flat();
      $('promptGrid').innerHTML = all.map(q => `<span class="prompt-chip" onclick="setQuery('${escapeAttr(q)}')">${escapeHtml(shorten(q, 38))}</span>`).join('');
    }

    function setQuery(q) { $('query').value = q; }

    async function askAgent() {
      const query = $('query').value.trim();
      if (!query) return;
      $('output').innerHTML = '<div class="empty">Running supervisor graph, tools, and render pipeline...</div>';
      try {
        const data = await fetchJson('/api/ask', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({query})
        });
        renderAgent(data);
      } catch (err) {
        $('output').innerHTML = `<div class="empty">Request failed: ${escapeHtml(err.message)}</div>`;
      }
    }

    function renderAgent(data) {
      const sql = data.sql_result || {};
      const rows = sql.rows || [];
      const citations = data.citations || [];
      const trace = data.trace_steps || [];
      const anomalies = data.anomaly_findings || [];
      const resultMeta = [
        ['Agent', cleanAgent(data.selected_agent || data.intent || 'unknown')],
        ['Intent', data.intent || 'unknown'],
        ['Confidence', data.confidence || 'low'],
        ['Rows', rows.length ? String(rows.length) : 'n/a'],
        ['Trace', data.trace_id || 'not written']
      ];
      let html = `
        <div class="result-meta">${resultMeta.map(([k,v]) => `<span class="badge">${escapeHtml(k)}: ${escapeHtml(v)}</span>`).join('')}</div>
        <h3>Answer</h3>
        <div class="answer-text">${formatAnswer(data.final_answer || 'No answer returned.')}</div>
      `;
      if (rows.length) {
        html += `<div class="data-grid"><div>${renderTable(rows)}</div><div>${renderChart(rows)}</div></div>`;
      }
      if (anomalies.length) {
        html += `<h3 style="margin-top:16px;">Anomaly Findings</h3>${renderTable(anomalies)}`;
      }
      html += renderFindings(data);
      html += renderEvidence(citations, data.retrieved_context || []);
      html += `
        <details>
          <summary>Technical details: SQL, trace, raw state</summary>
          ${sql.sql ? `<h4>SQL executed</h4><pre>${escapeHtml(sql.sql)}</pre>` : ''}
          ${data.generated_sql ? `<h4>Generated SQL</h4><pre>${escapeHtml(data.generated_sql)}</pre>` : ''}
          <h4>Trace timeline</h4>
          <div class="trace-list">${trace.length ? trace.map(t => `<div class="trace-step">${escapeHtml(JSON.stringify(t, null, 2))}</div>`).join('') : '<div class="muted">No trace steps returned.</div>'}</div>
          <h4>Raw response</h4><pre>${escapeHtml(JSON.stringify(data, null, 2))}</pre>
        </details>
      `;
      $('output').innerHTML = html;
    }

    function renderOverview(data) {
      const s = data.summary || {};
      let html = `
        <div class="result-meta">
          <span class="badge good">Lakehouse overview</span>
          <span class="badge">Countries: ${escapeHtml(String(s.country_rows ?? 0))}</span>
          <span class="badge">Airports: ${escapeHtml(String(s.airport_rows ?? 0))}</span>
          <span class="badge">Daily changes: ${escapeHtml(String(s.daily_anomaly_rows ?? 0))}</span>
          <span class="badge">Audit records: ${escapeHtml(String(s.audit_records ?? 0))}</span>
        </div>
        <h3>Operational Intelligence Overview</h3>
        <div class="muted">This is loaded directly from Silver/Gold/audit tools. Use the question box to investigate any section.</div>
      `;
      html += `<div class="data-grid"><div><h3>Top Aircraft-Origin Countries</h3>${renderTable((data.country_activity || {}).rows || [])}</div><div>${renderChart((data.country_activity || {}).rows || [])}</div></div>`;
      html += `<div class="data-grid"><div><h3>Top Airports</h3>${renderTable((data.airport_activity || {}).rows || [])}</div><div>${renderChart((data.airport_activity || {}).rows || [])}</div></div>`;
      html += `<h3 style="margin-top:16px;">Largest Daily Movement Changes</h3>${renderTable((data.daily_activity_changes || {}).rows || [])}`;
      html += `<details><summary>Overview technical details</summary><pre>${escapeHtml(JSON.stringify(data, null, 2))}</pre></details>`;
      $('output').innerHTML = html;
    }

    function renderFindings(data) {
      const cards = [];
      if (data.dq_findings && Object.keys(data.dq_findings).length) {
        cards.push(['Data Quality Findings', data.dq_findings]);
      }
      if (data.ops_findings && Object.keys(data.ops_findings).length) {
        cards.push(['Operations Findings', data.ops_findings]);
      }
      if (data.backfill_plan && Object.keys(data.backfill_plan).length) {
        cards.push(['Backfill Plan', data.backfill_plan]);
      }
      if (!cards.length) return '';
      return `<h3 style="margin-top:16px;">Structured Findings</h3><div class="evidence">` + cards.map(([title, value]) => `
        <div class="evidence-card"><strong>${escapeHtml(title)}</strong><pre>${escapeHtml(JSON.stringify(value, null, 2))}</pre></div>
      `).join('') + '</div>';
    }

    function renderEvidence(citations, context) {
      const evidence = citations.length ? citations : context.map(item => item.metadata || item);
      if (!evidence.length) return '';
      return `<h3 style="margin-top:16px;">Evidence And Citations</h3><div class="evidence">` + evidence.slice(0, 8).map(item => `
        <div class="evidence-card">
          <strong>${escapeHtml(item.source_file || item.source || item.path || 'source')}</strong>
          <div class="muted">${escapeHtml(item.layer || item.object_type || item.collection || '')}</div>
          <pre>${escapeHtml(JSON.stringify(item, null, 2))}</pre>
        </div>
      `).join('') + '</div>';
    }

    function renderTable(rows) {
      const cols = Object.keys(rows[0] || {}).slice(0, 10);
      return `<div class="table-wrap"><table><thead><tr>${cols.map(c => `<th>${escapeHtml(c)}</th>`).join('')}</tr></thead><tbody>` +
        rows.slice(0, 100).map(r => `<tr>${cols.map(c => `<td>${escapeHtml(String(r[c] ?? ''))}</td>`).join('')}</tr>`).join('') +
        `</tbody></table></div>`;
    }

    function renderChart(rows) {
      const metric = pickMetric(rows[0] || {});
      const label = pickLabel(rows[0] || {});
      if (!metric || !label) return '<div class="chart"><strong>Result shape</strong><div class="muted">No numeric chart metric detected.</div></div>';
      const top = rows.slice(0, 8);
      const max = Math.max(...top.map(r => Number(r[metric]) || 0), 1);
      return `<div class="chart"><strong>${escapeHtml(metric)} by ${escapeHtml(label)}</strong>` + top.map(r => {
        const value = Number(r[metric]) || 0;
        const width = Math.max(2, Math.round((value / max) * 100));
        return `<div class="bar-row"><span>${escapeHtml(String(r[label]))}</span><div class="bar-track"><div class="bar-fill" style="width:${width}%"></div></div><span>${escapeHtml(String(value))}</span></div>`;
      }).join('') + '</div>';
    }

    function pickMetric(row) {
      return ['total_movements','flight_count','total_flights','avg_movements','total_arrivals','total_departures','value','score'].find(k => typeof row[k] === 'number');
    }
    function pickLabel(row) {
      return ['airport','route','icao24','flight_date','hour_utc','entity','timestamp'].find(k => row[k] !== undefined);
    }

    async function indexDocs() {
      $('notice').textContent = 'Indexing docs into Qdrant/local vector cache...';
      const data = await fetchJson('/api/index/docs', {method:'POST'});
      $('notice').textContent = `Docs indexed. ${JSON.stringify(data)}`;
    }
    async function loadOverview() {
      $('output').innerHTML = '<div class="empty">Loading overview from Silver, Gold, and audit tools...</div>';
      try {
        const data = await fetchJson('/api/overview');
        renderOverview(data);
      } catch (err) {
        $('output').innerHTML = `<div class="empty">Overview failed: ${escapeHtml(err.message)}</div>`;
      }
    }
    async function indexLakehouse() {
      $('notice').textContent = 'Indexing lakehouse metadata...';
      const data = await fetchJson('/api/index/lakehouse', {method:'POST'});
      $('notice').textContent = `Lakehouse metadata indexed. ${JSON.stringify(data)}`;
    }
    async function runSuite() {
      $('output').innerHTML = '<div class="empty">Running AI smoke suite...</div>';
      const data = await fetchJson('/api/test-suite', {method:'POST'});
      $('output').innerHTML = `<h3>AI Test Suite</h3><div class="result-meta"><span class="badge ${data.passed === data.total ? 'good' : 'warn'}">${data.passed}/${data.total} passed</span></div>${renderTable(data.checks)}<details open><summary>Raw suite output</summary><pre>${escapeHtml(JSON.stringify(data, null, 2))}</pre></details>`;
    }
    function clearOutput() { $('output').innerHTML = '<div class="empty">Cleared. Ask another question.</div>'; }

    async function fetchJson(url, opts) {
      const res = await fetch(url, opts);
      if (!res.ok) throw new Error(await res.text());
      return await res.json();
    }
    function cleanAgent(name) { return String(name).replaceAll('_', ' ').replace(/\b\w/g, c => c.toUpperCase()); }
    function shorten(s, n) { return s.length > n ? s.slice(0, n - 1) + '...' : s; }
    function escapeHtml(s) { return String(s).replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m])); }
    function escapeAttr(s) { return escapeHtml(s).replaceAll('`', '&#96;'); }
    function formatAnswer(s) { return escapeHtml(s).replace(/```sql\n([\s\S]*?)```/g, '<details><summary>SQL used</summary><pre>$1</pre></details>'); }

    loadStatus().catch(err => {
      $('statusGrid').innerHTML = `<div class="card metric"><strong class="badge bad">Status failed</strong><div class="muted">${escapeHtml(err.message)}</div></div>`;
    });
  </script>
</body>
</html>
"""


app = create_app()
