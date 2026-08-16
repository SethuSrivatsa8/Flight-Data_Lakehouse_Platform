from ai.config.model_providers import HashEmbeddingModel
from ai.vectorstore.collection_schema import CollectionSpec
from ai.vectorstore.qdrant_client import QdrantVectorClient
from ai.vectorstore.retriever import AviationRetriever


def test_retriever_returns_source_metadata():
    embedder = HashEmbeddingModel(dimensions=16)
    client = QdrantVectorClient("memory://", prefer_memory=True)
    client.ensure_collection(CollectionSpec("aviation_docs", vector_size=16))
    payload = {"id": "1", "text": "Bronze writes _COMPLETE sentinels.", "source_file": "bronze/ingest.py", "layer": "bronze"}
    client.upsert("aviation_docs", [embedder.embed_query(payload["text"])], [payload])
    retriever = AviationRetriever(collection="aviation_docs", client=client, embedder=embedder)
    docs = retriever.retrieve("What writes sentinels?")
    assert docs
    assert docs[0].metadata["source_file"] == "bronze/ingest.py"
