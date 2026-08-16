from ai.agents.state import AgentState, redact_secrets


def test_recursive_trace_redaction_masks_nested_secrets():
    payload = {
        "safe": "ok",
        "nested": {
            "api_key": "abc",
            "items": [
                {"token": "secret-token"},
                {"password": "secret-password"},
                {"visible": "value"},
            ],
        },
    }
    redacted = redact_secrets(payload)
    assert redacted["safe"] == "ok"
    assert redacted["nested"]["api_key"] == "<redacted>"
    assert redacted["nested"]["items"][0]["token"] == "<redacted>"
    assert redacted["nested"]["items"][1]["password"] == "<redacted>"
    assert redacted["nested"]["items"][2]["visible"] == "value"


def test_agent_state_add_trace_redacts_nested_secret_values():
    state = AgentState(user_query="test")
    state.add_trace("tool", payload={"credentials": {"secret_key": "abc"}, "safe": "ok"})
    assert state.trace_steps[0]["payload"]["credentials"] == "<redacted>"
    assert state.trace_steps[0]["payload"]["safe"] == "ok"
