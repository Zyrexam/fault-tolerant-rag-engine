import asyncio
import os
import uuid

from sqlalchemy import delete, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.agent.executor import AgentExecutor, PostgresCheckpointStore
from app.agent.llm_client import MockAgentLLM
from app.db.models import AgentRun, RunStatus
from app.db.session import init_db

COST_PER_LLM_CALL = 0.03
DSN = os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")


class CountingLLM(MockAgentLLM):
    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    async def complete(self, messages: list[dict[str, object]]) -> str:
        self.calls += 1
        return await super().complete(messages)


async def fake_retrieve(tenant_id: str, query: str) -> list[str]:
    return [f"context for {query}", "shared context"]


async def main() -> None:
    engine = create_async_engine(make_url(DSN))
    await init_db(engine)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    store = PostgresCheckpointStore(factory)
    llm = CountingLLM()
    executor = AgentExecutor(store, llm, fake_retrieve, fail_at_step=2)
    run_id: uuid.UUID | None = None

    try:
        try:
            await executor.start("bench", "How does the agent resume?")
        except RuntimeError as exc:
            print(f"injected failure: {exc}")
        calls_after_failure = llm.calls

        async with factory() as session:
            run_id = (await session.execute(text("SELECT run_id FROM agent_runs LIMIT 1"))).scalar_one()

        executor.fail_at_step = None
        resumed = await executor.resume(run_id)

        fresh_calls = 3
        print(f"llm calls after failure : {calls_after_failure}")
        print(f"llm calls after resume  : {llm.calls}")
        print(f"fresh run would make    : {fresh_calls}")
        print(f"saved calls             : {resumed.saved_llm_calls}")
        print(f"saved cost              : ${resumed.saved_llm_calls * COST_PER_LLM_CALL:.2f}")
        print(f"run status              : {resumed.status}")
        assert resumed.status == RunStatus.COMPLETED
        assert llm.calls == fresh_calls
        assert resumed.saved_llm_calls == 2
    finally:
        if run_id is not None:
            async with factory() as session:
                await session.execute(delete(AgentRun).where(AgentRun.run_id == run_id))
                await session.commit()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
