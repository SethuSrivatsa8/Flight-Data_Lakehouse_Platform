from ai.rag.chunking import chunk_text
from ai.vectorstore.collection_schema import CollectionSpec
from ai.vectorstore.qdrant_client import QdrantVectorClient


def test_qdrant_collection_schema_can_be_created_in_memory():
    client = QdrantVectorClient("memory://", prefer_memory=True)
    client.ensure_collection(CollectionSpec("aviation_docs", vector_size=3))
    assert "aviation_docs" in client._memory.collections


def test_document_chunking_preserves_metadata():
    chunks = chunk_text("hello world " * 200, {"source_file": "bronze/ingest.py", "layer": "bronze"})
    assert chunks
    assert chunks[0]["source_file"] == "bronze/ingest.py"
    assert chunks[0]["layer"] == "bronze"
    assert "hash" in chunks[0]


def test_qdrant_required_mode_fails_when_unavailable():
    try:
        QdrantVectorClient("http://127.0.0.1:1", vector_mode="required")
    except RuntimeError as exc:
        assert "AI_VECTOR_MODE=required" in str(exc)
    else:
        raise AssertionError("expected required Qdrant mode to fail")
