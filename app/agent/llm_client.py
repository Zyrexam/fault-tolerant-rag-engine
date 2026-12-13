import logging
from typing import Any

import httpx

from app.config import Settings, settings

logger = logging.getLogger(__name__)

OLLAMA_BASE_URL = "http://127.0.0.1:11434/v1"
MAX_COMPLETION_TOKENS = 512


class AgentLLM:
    async def complete(self, messages: list[dict[str, Any]]) -> str:
        raise NotImplementedError


class LLMClient(AgentLLM):
    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str = "",
        timeout: float = 120.0,
        max_tokens: int = MAX_COMPLETION_TOKENS,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout = timeout
        self.max_tokens = max_tokens
        self._client = httpx.AsyncClient(timeout=timeout)

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        logger.info("LLM_REQUEST model=%s messages=%d", self.model, len(messages))
        response = await self._client.post(
            f"{self.base_url}/chat/completions",
            json={
                "model": self.model,
                "messages": messages,
                "temperature": 0.0,
                "max_tokens": self.max_tokens,
            },
            headers=headers,
        )
        response.raise_for_status()
        choices = response.json().get("choices") or []
        if not choices:
            return ""
        return str(choices[0].get("message", {}).get("content") or "")

    async def close(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> "LLMClient":
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()


class MockAgentLLM(AgentLLM):
    def __init__(self, canned_response: str | None = None) -> None:
        self._canned_response = canned_response

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        if self._canned_response is not None:
            return self._canned_response
        return str(messages[-1].get("content", "")) if messages else ""


def build_agent_llm(config: Settings | None = None) -> AgentLLM:
    cfg = config or settings
    if cfg.agent_llm == "mock":
        return MockAgentLLM()
    if not cfg.agent_llm_model:
        raise RuntimeError("AGENT_LLM_MODEL is required unless AGENT_LLM=mock")
    return LLMClient(
        cfg.agent_llm_base_url or OLLAMA_BASE_URL,
        cfg.agent_llm_model,
        cfg.agent_llm_api_key,
    )
