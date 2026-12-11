"""Checkpointed four-step agent: every completed step is persisted and replayed on resume."""

import time
import uuid
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.agent.llm_client import AgentLLM
from app.agent.retrieval import RetrieveFn, multi_query_rrf
from app.agent.steps import decompose_query, synthesize_answer, verify_facts
from app.config import settings
from app.db.models import AgentRun, AgentStep, RunStatus, StepStatus


@dataclass(frozen=True)
class RunRecord:
    run_id: uuid.UUID
    tenant_id: str
    query: str
    status: RunStatus
    final_answer: str | None
    total_llm_calls: int
    saved_llm_calls: int


@dataclass(frozen=True)
class StepRecord:
    step_index: int
    output: dict[str, Any]


@dataclass(frozen=True)
class AgentOutcome:
    run_id: uuid.UUID
    status: RunStatus
    answer: str | None
    total_llm_calls: int
    saved_llm_calls: int


class CheckpointStore(Protocol):
    async def create_run(self, tenant_id: str, query: str) -> uuid.UUID: ...
    async def get_run(self, run_id: uuid.UUID) -> RunRecord | None: ...
    async def get_completed_step(
        self, run_id: uuid.UUID, step_index: int
    ) -> StepRecord | None: ...
    async def save_step(
        self,
        run_id: uuid.UUID,
        step_index: int,
        step_name: str,
        input_json: dict[str, Any],
        output_json: dict[str, Any],
        status: StepStatus,
        duration_ms: float,
    ) -> None: ...
    async def update_run(
        self,
        run_id: uuid.UUID,
        *,
        status: RunStatus,
        final_answer: str | None,
        total_llm_calls: int,
        saved_llm_calls: int,
    ) -> None: ...


@dataclass(frozen=True)
class _Step:
    index: int
    name: str
    uses_llm: bool


STEPS: tuple[_Step, ...] = (
    _Step(0, "decompose_query", uses_llm=True),
    _Step(1, "hybrid_retrieve", uses_llm=False),
    _Step(2, "fact_verify", uses_llm=True),
    _Step(3, "synthesize_answer", uses_llm=True),
)


class AgentExecutor:
    def __init__(
        self,
        store: CheckpointStore,
        llm: AgentLLM,
        retrieve: RetrieveFn,
        *,
        fail_at_step: int | None = None,
        fusion_k: int = settings.fusion_k,
    ) -> None:
        self.store = store
        self.llm = llm
        self.retrieve = retrieve
        self.fail_at_step = fail_at_step
        self.fusion_k = fusion_k

    async def start(self, tenant_id: str, query: str) -> AgentOutcome:
        run_id = await self.store.create_run(tenant_id, query)
        return await self.execute(run_id)

    async def resume(self, run_id: uuid.UUID) -> AgentOutcome:
        return await self.execute(run_id)

    async def execute(self, run_id: uuid.UUID) -> AgentOutcome:
        run = await self.store.get_run(run_id)
        if run is None:
            raise LookupError(f"no agent run {run_id}")
        if run.status == RunStatus.COMPLETED:
            return AgentOutcome(
                run_id, run.status, run.final_answer, run.total_llm_calls, run.saved_llm_calls
            )

        total = run.total_llm_calls
        saved = run.saved_llm_calls
        state: dict[str, Any] = {}
        await self.store.update_run(
            run_id,
            status=RunStatus.RUNNING,
            final_answer=None,
            total_llm_calls=total,
            saved_llm_calls=saved,
        )

        for step in STEPS:
            checkpoint = await self.store.get_completed_step(run_id, step.index)
            if checkpoint is not None:
                state.update(checkpoint.output)
                saved += 1
                continue

            step_input = self._step_input(step, run, state)
            started = time.perf_counter()
            try:
                if self.fail_at_step == step.index:
                    raise RuntimeError(f"injected failure at step {step.index}")
                output = await self._run_step(step, run, state)
            except Exception as exc:
                await self.store.save_step(
                    run_id,
                    step.index,
                    step.name,
                    step_input,
                    {"error": f"{type(exc).__name__}: {exc}"},
                    StepStatus.FAILED,
                    (time.perf_counter() - started) * 1000,
                )
                await self.store.update_run(
                    run_id,
                    status=RunStatus.FAILED,
                    final_answer=None,
                    total_llm_calls=total,
                    saved_llm_calls=saved,
                )
                raise

            if step.uses_llm:
                total += 1
            await self.store.save_step(
                run_id,
                step.index,
                step.name,
                step_input,
                output,
                StepStatus.COMPLETED,
                (time.perf_counter() - started) * 1000,
            )
            state.update(output)

        answer = state.get("answer")
        await self.store.update_run(
            run_id,
            status=RunStatus.COMPLETED,
            final_answer=answer,
            total_llm_calls=total,
            saved_llm_calls=saved,
        )
        return AgentOutcome(run_id, RunStatus.COMPLETED, answer, total, saved)

    async def _run_step(
        self, step: _Step, run: RunRecord, state: dict[str, Any]
    ) -> dict[str, Any]:
        if step.index == 0:
            return {"sub_queries": await decompose_query(self.llm, run.query)}
        if step.index == 1:
            ranked_lists = [
                await self.retrieve(run.tenant_id, sub_query)
                for sub_query in state["sub_queries"]
            ]
            return {"contexts": multi_query_rrf(ranked_lists, top_k=self.fusion_k)}
        if step.index == 2:
            return {"verification": await verify_facts(self.llm, run.query, state["contexts"])}
        return {
            "answer": await synthesize_answer(
                self.llm,
                run.query,
                state["contexts"],
                state.get("verification", ""),
            )
        }

    @staticmethod
    def _step_input(step: _Step, run: RunRecord, state: dict[str, Any]) -> dict[str, Any]:
        if step.index == 0:
            return {"query": run.query}
        if step.index == 1:
            return {"sub_queries": list(state.get("sub_queries", []))}
        if step.index == 2:
            return {"query": run.query, "contexts": list(state.get("contexts", []))}
        return {
            "query": run.query,
            "contexts": list(state.get("contexts", [])),
            "verification": state.get("verification", ""),
        }


class PostgresCheckpointStore:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def create_run(self, tenant_id: str, query: str) -> uuid.UUID:
        async with self._session_factory() as session:
            run = AgentRun(tenant_id=tenant_id, query=query)
            session.add(run)
            await session.commit()
            return run.run_id

    async def get_run(self, run_id: uuid.UUID) -> RunRecord | None:
        async with self._session_factory() as session:
            run = await session.get(AgentRun, run_id)
            if run is None:
                return None
            return RunRecord(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                query=run.query,
                status=run.status,
                final_answer=run.final_answer,
                total_llm_calls=run.total_llm_calls,
                saved_llm_calls=run.saved_llm_calls,
            )

    async def get_completed_step(
        self, run_id: uuid.UUID, step_index: int
    ) -> StepRecord | None:
        async with self._session_factory() as session:
            statement = select(AgentStep).where(
                AgentStep.run_id == run_id,
                AgentStep.step_index == step_index,
                AgentStep.status == StepStatus.COMPLETED,
            )
            step = (await session.execute(statement)).scalars().first()
            if step is None:
                return None
            return StepRecord(step_index=step.step_index, output=dict(step.output_json))

    async def save_step(
        self,
        run_id: uuid.UUID,
        step_index: int,
        step_name: str,
        input_json: dict[str, Any],
        output_json: dict[str, Any],
        status: StepStatus,
        duration_ms: float,
    ) -> None:
        statement = insert(AgentStep).values(
            run_id=run_id,
            step_index=step_index,
            step_name=step_name,
            input_json=input_json,
            output_json=output_json,
            status=status,
            duration_ms=duration_ms,
        )
        statement = statement.on_conflict_do_update(
            constraint="uq_steps_run_index",
            set_={
                "step_name": statement.excluded.step_name,
                "input_json": statement.excluded.input_json,
                "output_json": statement.excluded.output_json,
                "status": statement.excluded.status,
                "duration_ms": statement.excluded.duration_ms,
            },
        )
        async with self._session_factory() as session:
            await session.execute(statement)
            await session.commit()

    async def update_run(
        self,
        run_id: uuid.UUID,
        *,
        status: RunStatus,
        final_answer: str | None,
        total_llm_calls: int,
        saved_llm_calls: int,
    ) -> None:
        async with self._session_factory() as session:
            await session.execute(
                update(AgentRun)
                .where(AgentRun.run_id == run_id)
                .values(
                    status=status,
                    final_answer=final_answer,
                    total_llm_calls=total_llm_calls,
                    saved_llm_calls=saved_llm_calls,
                )
            )
            await session.commit()


__all__ = [
    "STEPS",
    "AgentExecutor",
    "AgentOutcome",
    "CheckpointStore",
    "PostgresCheckpointStore",
    "RunRecord",
    "StepRecord",
]
