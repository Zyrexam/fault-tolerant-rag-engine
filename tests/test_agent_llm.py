from typing import Any

import pytest

from app.agent.llm_client import LLMClient, MockAgentLLM, build_agent_llm
from app.config import Settings


def _settings(**overrides: Any) -> Settings:
    return Settings(_env_file=None, **overrides)


def test_mock_runs_only_when_explicitly_requested() -> None:
    assert isinstance(build_agent_llm(_settings(agent_llm="mock")), MockAgentLLM)


def test_a_missing_model_is_a_configuration_error() -> None:
    with pytest.raises(RuntimeError, match="AGENT_LLM_MODEL"):
        build_agent_llm(_settings(agent_llm="", agent_llm_model=""))


async def test_a_configured_endpoint_builds_a_real_client() -> None:
    client = build_agent_llm(
        _settings(
            agent_llm_model="qwen2.5:0.5b",
            agent_llm_base_url="http://example:1234/v1",
        )
    )

    assert isinstance(client, LLMClient)
    assert client.base_url == "http://example:1234/v1"
    assert client.model == "qwen2.5:0.5b"
    assert client.timeout == 120.0
    await client.close()


async def test_the_default_endpoint_is_local_ollama() -> None:
    client = build_agent_llm(_settings(agent_llm_model="qwen2.5:0.5b"))

    assert isinstance(client, LLMClient)
    assert client.base_url == "http://127.0.0.1:11434/v1"
    await client.close()
