"""Run AI evaluation suite."""

from __future__ import annotations

from ai.evaluation.eval_runner import run_evaluation


def main() -> None:
    result = run_evaluation()
    print(f"Evaluation complete: {result['summary']}")


if __name__ == "__main__":
    main()
