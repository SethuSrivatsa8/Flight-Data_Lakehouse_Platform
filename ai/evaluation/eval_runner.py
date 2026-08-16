"""Golden-question evaluation runner."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ai.agents.supervisor_graph import SupervisorGraph
from ai.evaluation.agent_trace_eval import validate_trace_file


def _load_questions(path: Path) -> list[dict[str, Any]]:
    try:
        import yaml

        data = yaml.safe_load(path.read_text(encoding="utf-8"))
        return data.get("questions", [])
    except Exception:
        questions = []
        current: dict[str, Any] = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("- category:"):
                if current:
                    questions.append(current)
                current = {"category": line.split(":", 1)[1].strip()}
            elif line.startswith("question:"):
                current["question"] = line.split(":", 1)[1].strip()
            elif line.startswith("expected_intent:"):
                current["expected_intent"] = line.split(":", 1)[1].strip()
        if current:
            questions.append(current)
        return questions


def run_evaluation(
    questions_path: str | Path = "ai/evaluation/golden_questions.yaml",
    output_dir: str | Path = "reports",
) -> dict[str, Any]:
    out = Path(output_dir)
    out.mkdir(exist_ok=True)
    questions = _load_questions(Path(questions_path))
    graph = SupervisorGraph()
    results = []
    for item in questions:
        state = graph.run(item["question"])
        trace_path = Path("logs") / "ai_agent_traces" / f"{state.trace_id}.json"
        trace_eval = validate_trace_file(trace_path)
        results.append(
            {
                "category": item.get("category"),
                "question": item["question"],
                "expected_intent": item.get("expected_intent"),
                "actual_intent": state.intent,
                "selected_agent_correct": item.get("expected_intent") == state.intent,
                "has_confidence": state.confidence in {"high", "medium", "low"},
                "trace_generated": trace_eval["valid"],
                "errors": state.errors,
            }
        )
    passed = sum(1 for r in results if r["selected_agent_correct"] and r["has_confidence"] and r["trace_generated"])
    summary = {"total": len(results), "passed": passed, "failed": len(results) - passed}
    payload = {"summary": summary, "results": results}
    (out / "ai_eval_results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    md = ["# AI Evaluation Results", "", f"Passed: {passed}/{len(results)}", ""]
    for row in results:
        mark = "PASS" if row["selected_agent_correct"] else "FAIL"
        md.append(f"- {mark} [{row['category']}] {row['question']} -> {row['actual_intent']}")
    (out / "ai_eval_results.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    return payload
