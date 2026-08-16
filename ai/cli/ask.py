"""Ask the aviation RAG/supervisor from the command line."""

from __future__ import annotations

import argparse
import sys

from ai.agents.supervisor_graph import SupervisorGraph


def main() -> None:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    parser = argparse.ArgumentParser(description="Ask the Flight Lakehouse AI agent.")
    parser.add_argument("query", nargs="+")
    args = parser.parse_args()
    query = " ".join(args.query)
    state = SupervisorGraph().run(query)
    print(state.final_answer)
    if state.citations:
        print("\nCitations:")
        for citation in state.citations:
            print(f"- {citation.get('source_file')} score={citation.get('score')}")


if __name__ == "__main__":
    main()
