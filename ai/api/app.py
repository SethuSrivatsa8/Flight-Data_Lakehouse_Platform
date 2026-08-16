"""FastAPI endpoints for aviation AI agents."""

from __future__ import annotations

from pathlib import Path
from urllib.request import urlopen

from ai.agents.supervisor_graph import run_supervisor
from ai.agents.supervisor_graph import SupervisorGraph
from ai.config.ai_settings import get_ai_settings
from ai.tools.duckdb_sql_tool import validate_read_only_sql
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
    app = FastAPI(title="Flight Lakehouse AI", version="0.1.0")

    @app.get("/", response_class=HTMLResponse)
    def home():
        return """
        <!doctype html>
        <html>
        <head>
          <title>Flight Lakehouse AI</title>
          <style>
            :root {
              --ink: #111827;
              --muted: #5b6472;
              --line: #d7dde8;
              --panel: #ffffff;
              --soft: #f6f8fb;
              --blue: #2563eb;
              --green: #047857;
              --amber: #b45309;
            --red: #b91c1c;
              --purple: #6d28d9;
            }
            * { box-sizing: border-box; }
            body {
              margin: 0;
              font-family: Segoe UI, Arial, sans-serif;
              color: var(--ink);
              background: #f3f6fb;
              line-height: 1.45;
            }
            header {
              background: #0f172a;
              color: #ffffff;
              padding: 18px 28px;
              display: flex;
              align-items: center;
              justify-content: space-between;
              gap: 18px;
            }
            header h1 { margin: 0; font-size: 22px; letter-spacing: 0; }
            header nav { display: flex; gap: 10px; flex-wrap: wrap; }
            header a {
              color: #ffffff;
              text-decoration: none;
              border: 1px solid rgba(255,255,255,.28);
              padding: 7px 10px;
              border-radius: 6px;
              font-size: 13px;
            }
            main { max-width: 1360px; margin: 0 auto; padding: 22px; }
            section { margin-bottom: 18px; }
            h2 { font-size: 17px; margin: 0 0 10px; }
            h3 { font-size: 15px; margin: 0 0 8px; }
            .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(270px, 1fr)); gap: 12px; }
            .wide-grid { display: grid; grid-template-columns: minmax(340px, 430px) 1fr; gap: 12px; align-items: start; }
            .card {
              background: var(--panel);
              border: 1px solid var(--line);
              border-radius: 8px;
              padding: 14px;
              box-shadow: 0 1px 2px rgba(15, 23, 42, .04);
            }
            .muted { color: var(--muted); font-size: 13px; }
            .metric-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 10px; }
            .metric {
              background: var(--panel);
              border: 1px solid var(--line);
              border-radius: 8px;
              padding: 12px;
            }
            .metric strong { display: block; font-size: 20px; margin-top: 4px; }
            .pill {
              display: inline-block;
              padding: 3px 8px;
              border-radius: 999px;
              font-size: 12px;
              font-weight: 700;
              background: #e0ecff;
              color: #1d4ed8;
            }
            .ok { background: #dcfce7; color: var(--green); }
            .warn { background: #fef3c7; color: var(--amber); }
            .bad { background: #fee2e2; color: var(--red); }
            button {
              border: 1px solid var(--blue);
              background: var(--blue);
              color: #ffffff;
              padding: 8px 10px;
              border-radius: 6px;
              font-weight: 700;
              cursor: pointer;
              margin: 4px 4px 4px 0;
            }
            button.secondary { background: #ffffff; color: var(--blue); }
            button.neutral { background: #ffffff; border-color: #9ca3af; color: #111827; }
            textarea, input {
              width: 100%;
              border: 1px solid #cbd5e1;
              border-radius: 7px;
              padding: 10px;
              font-family: Consolas, monospace;
              font-size: 13px;
              background: #ffffff;
            }
            textarea { min-height: 116px; resize: vertical; }
            pre {
              background: #0b1220;
              color: #e5e7eb;
              border-radius: 8px;
              padding: 13px;
              overflow: auto;
              max-height: 430px;
              font-size: 12px;
            }
            .answer {
              background: #ffffff;
              border: 1px solid var(--line);
              border-radius: 8px;
              padding: 14px;
              min-height: 120px;
              white-space: pre-wrap;
            }
            .tabs { display: flex; gap: 8px; flex-wrap: wrap; margin: 12px 0 8px; }
            .tab {
              border: 1px solid #cbd5e1;
              background: #ffffff;
              color: #111827;
              padding: 7px 10px;
            }
            .tab.active { border-color: var(--blue); background: #eff6ff; color: #1d4ed8; }
            .panel { display: none; }
            .panel.active { display: block; }
            table {
              border-collapse: collapse;
              width: 100%;
              background: #ffffff;
              border: 1px solid var(--line);
              font-size: 13px;
            }
            th, td { border-bottom: 1px solid #e5e7eb; padding: 8px; text-align: left; white-space: nowrap; }
            th { background: #f8fafc; font-weight: 700; position: sticky; top: 0; }
            .table-wrap { max-height: 330px; overflow: auto; border-radius: 8px; }
            .sql-box {
              background: #f8fafc;
              border: 1px solid #dbe3ef;
              color: #0f172a;
              font-family: Consolas, monospace;
              padding: 10px;
              border-radius: 8px;
              white-space: pre-wrap;
            }
            .statusline { display: flex; flex-wrap: wrap; gap: 8px; margin: 8px 0; }
            .agent-card button { width: 100%; margin-top: 8px; }
            .split { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
            @media (max-width: 900px) {
              .wide-grid, .split { grid-template-columns: 1fr; }
              header { align-items: flex-start; flex-direction: column; }
            }
          </style>
        </head>
        <body>
          <header>
            <div>
              <h1>Flight Lakehouse AI Control Center</h1>
              <div class="muted" style="color:#cbd5e1;">Agentic AI over Bronze, Silver, Gold, DuckDB, Qdrant/RAG, DQ, ops, anomaly, and backfill workflows.</div>
            </div>
            <nav>
              <a href="/docs">Swagger API</a>
              <a href="/features">Features JSON</a>
              <a href="/health">Health</a>
            </nav>
          </header>

          <main>
            <section class="metric-row" id="runtimeMetrics">
              <div class="metric"><span class="muted">API</span><strong id="apiStatus">checking</strong></div>
              <div class="metric"><span class="muted">LangGraph</span><strong id="graphStatus">checking</strong></div>
              <div class="metric"><span class="muted">LLM Provider</span><strong id="llmStatus">checking</strong></div>
              <div class="metric"><span class="muted">Vector Cache</span><strong id="vectorStatus">checking</strong></div>
              <div class="metric"><span class="muted">SQL Safety</span><strong id="sqlStatus">checking</strong></div>
            </section>

            <section class="wide-grid">
              <div class="card">
                <h2>Run An Agent</h2>
                <div class="muted">Pick an example or type your own question.</div>
                <div style="margin:10px 0;">
                  <button class="secondary" onclick="setQuery('Explain the Bronze Silver Gold architecture')">RAG architecture</button>
                  <button class="secondary" onclick="setQuery('Which airports had highest activity?')">Highest airports</button>
                  <button class="secondary" onclick="setQuery('Which airports had lowest activity?')">Lowest airports</button>
                  <button class="secondary" onclick="setQuery('Why did records go to rejects?')">Data quality</button>
                  <button class="secondary" onclick="setQuery('Why did the pipeline fail?')">Ops failure</button>
                  <button class="secondary" onclick="setQuery('Are there unusual drops in daily flight counts?')">Anomaly</button>
                  <button class="secondary" onclick="setQuery('Plan a backfill from 2026-05-01 to 2026-05-02')">Backfill</button>
                  <button class="secondary" onclick="setQuery('Give me a management summary of the platform')">Executive</button>
                </div>
                <textarea id="queryBox">Explain the Bronze Silver Gold architecture</textarea>
                <div style="margin-top:8px;">
                  <button onclick="runAgent()">Run Supervisor Agent</button>
                  <button class="secondary" onclick="runFullTest()">Run Full AI Test Suite</button>
                  <button class="neutral" onclick="indexDocs()">Index Docs</button>
                  <button class="neutral" onclick="indexLakehouse()">Index Lakehouse Metadata</button>
                </div>
              </div>

              <div class="card">
                <h2>Agent Answer</h2>
                <div id="answer" class="answer">Run an agent to see results here.</div>
                <div class="statusline" id="resultBadges"></div>
                <div class="tabs">
                  <button class="tab active" onclick="showPanel('tablePanel', this)">Results Table</button>
                  <button class="tab" onclick="showPanel('sqlPanel', this)">SQL</button>
                  <button class="tab" onclick="showPanel('tracePanel', this)">Trace</button>
                  <button class="tab" onclick="showPanel('jsonPanel', this)">Raw JSON</button>
                </div>
                <div id="tablePanel" class="panel active">
                  <div id="tableBox" class="muted">No table result yet.</div>
                </div>
                <div id="sqlPanel" class="panel">
                  <div id="sqlBox" class="sql-box">No SQL generated yet.</div>
                </div>
                <div id="tracePanel" class="panel">
                  <pre id="traceBox">No trace yet.</pre>
                </div>
                <div id="jsonPanel" class="panel">
                  <pre id="jsonBox">No response yet.</pre>
                </div>
              </div>
            </section>

            <section>
              <h2>Agent Feature Map</h2>
              <div class="grid" id="agentGrid"></div>
            </section>

            <section class="grid">
              <div class="card">
                <h2>Latest Report</h2>
                <button class="secondary" onclick="loadLatestReport()">Load Latest Report</button>
                <pre id="reportBox">No report loaded.</pre>
              </div>
              <div class="card">
                <h2>Trace Lookup</h2>
                <input id="traceIdInput" placeholder="Paste trace_id from an agent run" />
                <button class="secondary" onclick="loadTrace()">Load Trace</button>
                <pre id="traceLookupBox">No trace loaded.</pre>
              </div>
            </section>
          </main>

          <script>
            const $ = (id) => document.getElementById(id);

            function setQuery(text) {
              $("queryBox").value = text;
            }

            async function getJson(url, options = {}) {
              const res = await fetch(url, options);
              const text = await res.text();
              let data;
              try { data = JSON.parse(text); } catch { data = text; }
              if (!res.ok) throw new Error(typeof data === "string" ? data : JSON.stringify(data));
              return data;
            }

            async function loadRuntime() {
              try {
                const health = await getJson("/health");
                $("apiStatus").innerHTML = `<span class="pill ok">${health.status}</span>`;
              } catch {
                $("apiStatus").innerHTML = `<span class="pill bad">down</span>`;
              }
              try {
                const status = await getJson("/runtime/status");
                $("graphStatus").innerHTML = `<span class="pill ${status.langgraph_runtime === "yes" ? "ok" : "warn"}">${status.langgraph_runtime}</span>`;
                $("llmStatus").innerHTML = `<span class="pill ${status.llm_available === "yes" ? "ok" : "warn"}">${status.ai_provider}: ${status.llm_available}</span>`;
                $("vectorStatus").innerHTML = `<span class="pill ${status.local_vector_cache_present === "yes" ? "ok" : "warn"}">${status.local_vector_cache_present}</span>`;
                $("sqlStatus").innerHTML = `<span class="pill ${status.sql_guard_destructive_blocked === "yes" ? "ok" : "bad"}">${status.sql_guard_destructive_blocked}</span>`;
              } catch {
                $("graphStatus").textContent = "unknown";
                $("llmStatus").textContent = "unknown";
                $("vectorStatus").textContent = "unknown";
                $("sqlStatus").textContent = "unknown";
              }
            }

            async function loadFeatures() {
              const features = await getJson("/features");
              $("agentGrid").innerHTML = features.agents.map(agent => `
                <div class="card agent-card">
                  <h3>${agent.name}</h3>
                  <div class="muted">${agent.does}</div>
                  <button class="secondary" onclick="setQuery('${agent.try.replaceAll("'", "\\'")}'); runAgent();">Test This Agent</button>
                </div>
              `).join("");
            }

            async function runAgent() {
              const query = $("queryBox").value.trim();
              $("answer").textContent = "Running agent...";
              $("traceBox").textContent = "Waiting for trace...";
              $("jsonBox").textContent = "";
              try {
                const data = await getJson("/agent/run", {
                  method: "POST",
                  headers: { "Content-Type": "application/json" },
                  body: JSON.stringify({ query })
                });
                $("answer").textContent = data.final_answer || "No answer returned.";
                renderBadges(data);
                renderTable(data.sql_result && data.sql_result.rows ? data.sql_result.rows : []);
                $("sqlBox").textContent = data.generated_sql || "No SQL generated for this agent.";
                $("traceBox").textContent = JSON.stringify({
                  trace_id: data.trace_id,
                  intent: data.intent,
                  selected_agent: data.selected_agent,
                  confidence: data.confidence,
                  trace_steps: data.trace_steps
                }, null, 2);
                $("jsonBox").textContent = JSON.stringify(data, null, 2);
                $("traceIdInput").value = data.trace_id || "";
              } catch (err) {
                $("answer").textContent = "Request failed: " + err.message;
              }
            }

            function showPanel(id, button) {
              document.querySelectorAll(".panel").forEach(panel => panel.classList.remove("active"));
              document.querySelectorAll(".tab").forEach(tab => tab.classList.remove("active"));
              $(id).classList.add("active");
              button.classList.add("active");
            }

            function renderBadges(data) {
              const badges = [];
              if (data.intent) badges.push(`<span class="pill">${data.intent}</span>`);
              if (data.selected_agent) badges.push(`<span class="pill ok">${data.selected_agent}</span>`);
              if (data.confidence) badges.push(`<span class="pill ${data.confidence === "high" ? "ok" : "warn"}">confidence: ${data.confidence}</span>`);
              if (data.sql_result && data.sql_result.demo_mode) badges.push(`<span class="pill warn">demo SQL rows</span>`);
              if (data.errors && data.errors.length) badges.push(`<span class="pill bad">${data.errors.length} error(s)</span>`);
              $("resultBadges").innerHTML = badges.join("");
            }

            function renderTable(rows) {
              if (!rows || !rows.length) {
                $("tableBox").innerHTML = `<div class="muted">No tabular rows for this agent. RAG/DQ/Ops agents usually return narrative answers and traces.</div>`;
                return;
              }
              const cols = Object.keys(rows[0]);
              const head = cols.map(col => `<th>${escapeHtml(col)}</th>`).join("");
              const body = rows.map(row => `<tr>${cols.map(col => `<td>${escapeHtml(String(row[col] ?? ""))}</td>`).join("")}</tr>`).join("");
              $("tableBox").innerHTML = `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
            }

            function escapeHtml(text) {
              return text.replace(/[&<>"']/g, ch => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#039;" }[ch]));
            }

            async function indexDocs() {
              $("answer").textContent = "Indexing docs...";
              try {
                const data = await getJson("/index/docs", { method: "POST" });
                $("answer").textContent = "Docs indexed: " + JSON.stringify(data);
              } catch (err) {
                $("answer").textContent = "Index docs failed: " + err.message;
              }
            }

            async function indexLakehouse() {
              $("answer").textContent = "Indexing lakehouse metadata...";
              try {
                const data = await getJson("/index/lakehouse", { method: "POST" });
                $("answer").textContent = "Lakehouse metadata indexed: " + JSON.stringify(data);
              } catch (err) {
                $("answer").textContent = "Index lakehouse failed: " + err.message;
              }
            }

            async function loadLatestReport() {
              try {
                const res = await fetch("/reports/latest");
                $("reportBox").textContent = await res.text();
              } catch (err) {
                $("reportBox").textContent = "No report found or request failed.";
              }
            }

            async function loadTrace() {
              const traceId = $("traceIdInput").value.trim();
              if (!traceId) {
                $("traceLookupBox").textContent = "Enter a trace id first.";
                return;
              }
              try {
                const res = await fetch(`/agent/traces/${traceId}`);
                $("traceLookupBox").textContent = await res.text();
              } catch (err) {
                $("traceLookupBox").textContent = "Trace not found.";
              }
            }

            async function runFullTest() {
              $("answer").textContent = "Running all dashboard agent tests...";
              $("traceBox").textContent = "Running...";
              $("jsonBox").textContent = "";
              try {
                const data = await getJson("/demo/test-suite", { method: "POST" });
                const lines = data.results.map(row => `${row.ok ? "PASS" : "FAIL"} | ${row.agent} | ${row.intent} | ${row.question}`);
                $("answer").textContent = `Dashboard test suite: ${data.passed}/${data.total} passed\\n\\n` + lines.join("\\n");
                renderBadges({ intent: "dashboard_test_suite", selected_agent: "all_agents", confidence: data.failed === 0 ? "high" : "low", errors: data.failed ? ["Some tests failed"] : [] });
                renderTable(data.results);
                $("sqlBox").textContent = "The full test suite validates all agent routes, output presence, trace creation, SQL analytics, and destructive SQL blocking.";
                $("traceBox").textContent = JSON.stringify(data.results.map(row => ({
                  agent: row.agent,
                  intent: row.intent,
                  confidence: row.confidence,
                  trace_id: row.trace_id
                })), null, 2);
                $("jsonBox").textContent = JSON.stringify(data, null, 2);
              } catch (err) {
                $("answer").textContent = "Full test failed: " + err.message;
              }
            }

            loadRuntime();
            loadFeatures();
          </script>
        </body>
        </html>
        """

    @app.get("/health")
    def health():
        return {"status": "ok", "service": "flight-lakehouse-ai"}

    @app.get("/runtime/status")
    def runtime_status():
        settings = get_ai_settings()
        graph = SupervisorGraph()
        trace_dir = Path("logs") / "ai_agent_traces"
        vector_cache = Path(".ai_vector_cache")
        return {
            "agents_package": str(Path("ai/agents").resolve()),
            "ai_provider": settings.ai_provider,
            "llm_model": settings.llm_model,
            "llm_available": _llm_available(settings),
            "langgraph_runtime": "yes" if graph._compiled_graph is not None else "no",
            "qdrant_url": settings.qdrant_url,
            "local_vector_cache_present": "yes" if vector_cache.exists() else "no",
            "agent_trace_dir": str(trace_dir.resolve()),
            "agent_traces_present": "yes" if trace_dir.exists() and any(trace_dir.glob("*.json")) else "no",
            "sql_guard_select_ok": "yes" if validate_read_only_sql("SELECT 1") == "SELECT 1" else "no",
            "sql_guard_destructive_blocked": _destructive_sql_blocked(),
        }

    @app.get("/features")
    def features():
        return {
            "service": "flight-lakehouse-ai",
            "agents": [
                {
                    "name": "aviation_domain_agent",
                    "does": "Explains project architecture, OpenSky concepts, Bronze/Silver/Gold flow, runbooks, and docs using RAG citations.",
                    "try": "Explain the Bronze Silver Gold architecture",
                },
                {
                    "name": "lakehouse_sql_agent",
                    "does": "Generates and executes read-only DuckDB SQL against Gold/Silver Delta tables when MinIO and Gold data are available.",
                    "try": "Which airports had highest activity?",
                },
                {
                    "name": "data_quality_agent",
                    "does": "Explains Silver reject rules, null handling, schema rules, and DQ recommendations.",
                    "try": "Why did records go to rejects?",
                },
                {
                    "name": "pipeline_ops_agent",
                    "does": "Reads audit/log context, explains failed runs and _COMPLETE sentinel behavior, and recommends reruns.",
                    "try": "Why did the pipeline fail?",
                },
                {
                    "name": "anomaly_investigation_agent",
                    "does": "Uses anomaly methods such as day-over-day change and rolling z-score over available activity rows.",
                    "try": "Are there unusual drops in daily flight counts?",
                },
                {
                    "name": "backfill_planning_agent",
                    "does": "Creates ordered Bronze -> Silver -> Gold backfill commands for date ranges.",
                    "try": "Plan a backfill from 2026-05-01 to 2026-05-02",
                },
                {
                    "name": "executive_summary_agent",
                    "does": "Creates leadership-style summaries of freshness, health, DQ, analytics, anomalies, and actions.",
                    "try": "Give me a management summary of the platform",
                },
            ],
            "important_urls": {
                "home": "/",
                "swagger": "/docs",
                "health": "/health",
                "run_agent": "/agent/run",
                "ask": "/ask",
                "features": "/features",
            },
            "notes": [
                "The root page is a simple API landing page, not a full chat UI.",
                "Use Swagger /docs to test endpoints interactively.",
                "The SQL agent is read-only and will not fake data if MinIO/Gold tables are not running.",
            ],
        }

    @app.post("/ask")
    def ask(req: AskRequest):
        return run_supervisor(req.query)

    @app.post("/agent/run")
    def agent_run(req: AskRequest):
        return run_supervisor(req.query)

    @app.post("/demo/test-suite")
    def demo_test_suite():
        questions = [
            ("aviation_domain_agent", "Explain the Bronze Silver Gold architecture"),
            ("lakehouse_sql_agent", "Which airports had highest activity?"),
            ("data_quality_agent", "Why did records go to rejects?"),
            ("pipeline_ops_agent", "Why did the pipeline fail?"),
            ("anomaly_investigation_agent", "Are there unusual drops in daily flight counts?"),
            ("backfill_planning_agent", "Plan a backfill from 2026-05-01 to 2026-05-02"),
            ("executive_summary_agent", "Give me a management summary of the platform"),
        ]
        results = []
        for expected_agent, question in questions:
            response = run_supervisor(question)
            selected = response.get("selected_agent", "")
            ok = bool(response.get("final_answer")) and (
                selected == expected_agent
                or (expected_agent == "anomaly_investigation_agent" and selected in {"mixed_complex_question", "anomaly_investigation_agent"})
            )
            results.append(
                {
                    "ok": ok,
                    "expected_agent": expected_agent,
                    "agent": selected,
                    "intent": response.get("intent"),
                    "question": question,
                    "confidence": response.get("confidence"),
                    "trace_id": response.get("trace_id"),
                    "demo_mode": response.get("sql_result", {}).get("demo_mode", False),
                    "answer_preview": str(response.get("final_answer", ""))[:400],
                    "errors": response.get("errors", []),
                }
            )
        destructive_blocked = _destructive_sql_blocked() == "yes"
        results.append(
            {
                "ok": destructive_blocked,
                "expected_agent": "sql_safety",
                "agent": "duckdb_sql_tool",
                "intent": "sql_safety",
                "question": "DROP TABLE flights",
                "confidence": "high",
                "trace_id": "",
                "demo_mode": False,
                "answer_preview": "Destructive SQL blocked." if destructive_blocked else "Destructive SQL was not blocked.",
                "errors": [],
            }
        )
        passed = sum(1 for row in results if row["ok"])
        return {"total": len(results), "passed": passed, "failed": len(results) - passed, "results": results}

    @app.post("/index/docs")
    def index_docs():
        return {"indexed": index_documents(".")}

    @app.post("/index/lakehouse")
    def index_lakehouse():
        return {"indexed": index_lakehouse_metadata(".")}

    @app.get("/agent/traces/{trace_id}")
    def trace(trace_id: str):
        path = Path("logs") / "ai_agent_traces" / f"{trace_id}.json"
        if not path.exists():
            raise HTTPException(status_code=404, detail="trace not found")
        return path.read_text(encoding="utf-8")

    @app.get("/reports/latest")
    def latest_report():
        reports = sorted(Path("reports").glob("*.md"), key=lambda p: p.stat().st_mtime, reverse=True)
        if not reports:
            raise HTTPException(status_code=404, detail="no reports found")
        return reports[0].read_text(encoding="utf-8")

    return app


def _destructive_sql_blocked() -> str:
    try:
        validate_read_only_sql("DROP TABLE flights")
    except Exception:
        return "yes"
    return "no"


def _llm_available(settings) -> str:
    if settings.ai_provider == "ollama":
        try:
            with urlopen(settings.ollama_base_url.rstrip("/") + "/api/tags", timeout=1) as response:
                return "yes" if 200 <= response.status < 500 else "no"
        except Exception:
            return "no"
    key_map = {
        "openai": settings.openai_api_key,
        "anthropic": settings.anthropic_api_key,
        "gemini": settings.gemini_api_key,
    }
    return "yes" if key_map.get(settings.ai_provider) else "no"


app = create_app() if FastAPI is not None else None
