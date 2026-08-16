from ai.evaluation.eval_runner import run_evaluation


def test_eval_runner_writes_json_and_markdown(tmp_path):
    questions = tmp_path / "questions.yaml"
    questions.write_text(
        "questions:\n"
        "  - category: test\n"
        "    question: Plan a backfill from 2026-05-01 to 2026-05-02\n"
        "    expected_intent: backfill_planning\n",
        encoding="utf-8",
    )
    result = run_evaluation(questions, tmp_path)
    assert result["summary"]["total"] == 1
    assert (tmp_path / "ai_eval_results.json").exists()
    assert (tmp_path / "ai_eval_results.md").exists()
