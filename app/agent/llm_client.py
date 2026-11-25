"""Async OpenAI-compatible LLM client + deterministic mock for agent executor tests."""

from typing import Any

import httpx


class AgentLLM:
    """Interface used by the agent executor: one async complete() per step."""

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        raise NotImplementedError


class LLMClient(AgentLLM):
    """Async client for an OpenAI-compatible chat completions endpoint."""

    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str = "",
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self._client = httpx.AsyncClient(timeout=timeout)

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        response = await self._client.post(
            f"{self.base_url}/chat/completions",
            json={"model": self.model, "messages": messages},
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
    """Deterministic mock for the agent executor: canned response, or echo of the last message."""

    def __init__(self, canned_response: str | None = None) -> None:
        self._canned_response = canned_response

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        if self._canned_response is not None:
            return self._canned_response
        return str(messages[-1].get("content", "")) if messages else ""
