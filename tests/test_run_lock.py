import asyncio
import os

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.agent.executor import AgentExecutor, PostgresCheckpointStore, RunLocked
from app.agent.llm_client import OLLAMA_BASE_URL, LLMClient
from app.agent.retrieval import make_retriever
from app.db.models import AgentStep, RunStatus

MODEL = os.environ.get("AGENT_LLM_MODEL", "qwen2.5:1.5b")


@pytest.mark.requires_ollama
async def test_a_concurrent_resume_is_locked_out(db: AsyncEngine) -> None:
    factory = async_sessionmaker(db, expire_on_commit=False)
    store = PostgresCheckpointStore(factory)
    run_id = await store.create_run("acme", "What retry backoff does the worker use?")
    llm = LLMClient(OLLAMA_BASE_URL, MODEL)
    executor = AgentExecutor(store, llm, make_retriever(factory))
    try:
        first = asyncio.create_task(executor.resume(run_id))
        await asyncio.sleep(0.5)
        with pytest.raises(RunLocked):
            await executor.resume(run_id)
        outcome = await first
        again = await executor.resume(run_id)
    finally:
        await llm.close()

    assert outcome.status == RunStatus.COMPLETED
    assert again == outcome
    async with factory() as session:
        rows = (
            (await session.execute(select(AgentStep).where(AgentStep.run_id == run_id)))
            .scalars()
            .all()
        )
    assert sorted(row.step_index for row in rows) == [0, 1, 2, 3]
