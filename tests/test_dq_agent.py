from pathlib import Path

from ai.agents.data_quality_agent import DataQualityAgent
from ai.agents.state import AgentState
from ai.tools.dq_report_tool import DQReportTool


def test_dq_agent_summarizes_rules():
    state = DataQualityAgent().run(AgentState(user_query="summarize DQ rejects"))
    assert "required/null rules" in state.final_answer
    assert "No live reject outputs found. Only fixture data is available." in state.final_answer
    assert state.dq_findings["rules"]


def test_dq_tool_summarizes_sample_rejects():
    tool = DQReportTool()
    records = tool.read_rejects_jsonl(Path("tests/fixtures/sample_rejects.jsonl"))
    summary = tool.summarize_rejects(records)
    assert summary["total_rejects"] == 3
    assert summary["by_reason"]["icao24 is null"] == 2
