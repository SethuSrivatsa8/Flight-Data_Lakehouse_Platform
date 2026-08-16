"""Aviation domain and architecture RAG agent."""

from __future__ import annotations

from ai.agents.state import AgentState
from ai.rag.aviation_rag_chain import AviationRAGChain


class AviationDomainAgent:
    name = "aviation_domain_agent"

    def __init__(self, rag_chain: AviationRAGChain | None = None):
        self.rag_chain = rag_chain or AviationRAGChain()

    def run(self, state: AgentState) -> AgentState:
        result = self.rag_chain.ask(state.user_query)
        state.final_answer = result["answer"]
        state.citations = result.get("citations", [])
        state.confidence = result.get("confidence", "medium")
        state.add_trace(self.name, citations=len(state.citations), confidence=state.confidence)
        return state
