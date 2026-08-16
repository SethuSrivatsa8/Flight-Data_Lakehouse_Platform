from pathlib import Path

from ai.tools.audit_log_tool import AuditLogTool
from ai.tools.bronze_completion_tool import BronzeCompletionTool


def test_audit_log_tool_summarizes_sample_audit():
    tool = AuditLogTool(".")
    records = tool.read_jsonl_file("tests/fixtures/sample_audit_bronze.jsonl")
    summary = tool.summarize(records)
    assert summary["total_records"] == 2
    assert summary["statuses"]["success"] == 1


def test_bronze_completion_tool_detects_missing_complete(tmp_path):
    prefix = tmp_path / "states" / "dt=2026-05-09" / "ingestion_id=x"
    prefix.mkdir(parents=True)
    (prefix / "page=0001.json.gz").write_bytes(b"x")
    status = BronzeCompletionTool().check_local_prefix(prefix)
    assert not status.complete
    assert "Missing _COMPLETE" in status.recommendation


def test_bronze_completion_tool_detects_date_partition_complete(tmp_path):
    complete = tmp_path / "states" / "dt=2026-05-09" / "ingestion_id=x" / "_COMPLETE"
    complete.parent.mkdir(parents=True)
    complete.write_text("{}", encoding="utf-8")
    status = BronzeCompletionTool().check_local_date_partition(tmp_path, "states", "2026-05-09")
    assert status.complete
    assert status.object_count == 1
