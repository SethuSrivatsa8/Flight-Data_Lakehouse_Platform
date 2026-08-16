from ai.agents.supervisor_graph import SupervisorGraph


def test_supervisor_routes_to_correct_agent():
    state = SupervisorGraph().run("Plan a backfill from 2026-05-01 to 2026-05-02")
    assert state.intent == "backfill_planning"
    assert state.backfill_plan["commands"]
    assert state.trace_id
