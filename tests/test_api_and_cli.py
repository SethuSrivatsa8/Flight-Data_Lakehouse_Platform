import subprocess
import sys


def test_api_health_endpoint_if_fastapi_available():
    try:
        from fastapi.testclient import TestClient
        from ai.api.app import app
    except Exception:
        return
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_cli_ask_command_starts_successfully():
    result = subprocess.run(
        [sys.executable, "-m", "ai.cli.ask", "Plan", "a", "backfill", "from", "2026-05-01", "to", "2026-05-02"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0
    assert "Bronze" in result.stdout
