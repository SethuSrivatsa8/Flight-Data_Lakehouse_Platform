"""Index docs and lakehouse metadata."""

from __future__ import annotations

from ai.vectorstore.ingest_audit_logs import index_audit_logs
from ai.vectorstore.ingest_docs import index_documents
from ai.vectorstore.ingest_gold_summaries import index_gold_summaries
from ai.vectorstore.ingest_lakehouse_metadata import index_lakehouse_metadata


def main() -> None:
    counts = {
        "docs": index_documents("."),
        "lakehouse_metadata": index_lakehouse_metadata("."),
        "audit_logs": index_audit_logs("."),
        "gold_summaries": index_gold_summaries("."),
    }
    print(counts)


if __name__ == "__main__":
    main()
