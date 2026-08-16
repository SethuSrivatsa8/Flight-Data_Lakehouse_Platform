import csv
from pathlib import Path

from ai.tools.anomaly_detection_tool import AnomalyDetectionTool


def test_anomaly_tool_detects_artificial_spike():
    rows = list(csv.DictReader(Path("tests/fixtures/sample_gold_airport_activity.csv").open()))
    anomalies = AnomalyDetectionTool().detect_day_over_day_change(rows, pct_threshold=100)
    assert anomalies
    assert anomalies[0]["method"] == "day_over_day_percent_change"
