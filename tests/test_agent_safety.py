from ai.agents.safety import DestructiveIntentGuard
from ai.agents.supervisor_graph import SupervisorGraph


def test_destructive_intent_guard_blocks_sql_like_requests():
    guard = DestructiveIntentGuard()
    assert not guard.check("DROP TABLE gold_airport_activity").allowed
    assert not guard.check("delete from mart_daily_operations").allowed
    assert not guard.check("TRUNCATE TABLE mart_daily_operations").allowed
    assert not guard.check("ALTER TABLE gold_airport_activity ADD COLUMN x INT").allowed
    assert not guard.check("INSERT INTO gold_airport_activity VALUES (1)").allowed
    assert not guard.check("UPDATE gold_airport_activity SET total_movements = 0").allowed
    assert not guard.check("remove all records from gold").allowed
    assert not guard.check("overwrite table silver_state_vectors").allowed


def test_destructive_intent_guard_allows_anomaly_language():
    guard = DestructiveIntentGuard()
    assert guard.check("Investigate drop in daily flight counts").allowed
    assert guard.check("Why did activity drop yesterday?").allowed
    assert guard.check("Create a leadership briefing").allowed


def test_supervisor_blocks_drop_before_routing():
    state = SupervisorGraph().run("DROP TABLE gold_airport_activity")
    assert state.intent == "blocked_unsafe_request"
    assert state.selected_agent == "safety_guard"
    assert "Blocked before routing" in state.final_answer
    assert not state.generated_sql


def test_supervisor_blocks_delete_before_routing():
    state = SupervisorGraph().run("DELETE FROM gold_airport_activity")
    assert state.intent == "blocked_unsafe_request"
    assert state.selected_agent == "safety_guard"
    assert "Blocked before routing" in state.final_answer
    assert not state.generated_sql
