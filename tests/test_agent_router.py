from ai.agents.router import AgentRouter


def test_router_classifies_common_questions():
    router = AgentRouter()
    assert router.classify("Which airports had the highest activity?") == "sql_analytics_question"
    assert router.classify("Why did records go to rejects?") == "data_quality_question"
    assert router.classify("Plan a backfill from 2026-05-01 to 2026-05-02") == "backfill_planning"
    assert router.classify("Why did the pipeline fail?") == "pipeline_failure_question"
    assert router.classify("Are there unusual drops in daily flight counts?") == "anomaly_investigation"
