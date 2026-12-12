import time
import uuid
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy import Update, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.agent.llm_client import AgentLLM
from app.agent.retrieval import RetrieveFn, multi_query_rrf
from app.agent.steps import decompose_query, synthesize_answer, verify_facts
from app.config import settings
from app.db.models import AgentRun, AgentStep, RunStatus, StepStatus
from app.metrics import AGENT_STEPS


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
class RunProgress:
    status: RunStatus
    final_answer: str | None
    total_llm_calls: int
    saved_llm_calls: int


class RunLocked(RuntimeError):
    def __init__(self, run_id: uuid.UUID) -> None:
        super().__init__(f"run {run_id} is already executing")
        self.run_id = run_id


@dataclass(frozen=True)
class AgentOutcome:
    run_id: uuid.UUID
    status: RunStatus
    answer: str | None
    total_llm_calls: int
    saved_llm_calls: int


class CheckpointStore(Protocol):
    async def create_run(self, tenant_id: str, query: str) -> uuid.UUID: ...
    async def lock_run(self, run_id: uuid.UUID) -> None: ...
    async def unlock_run(self, run_id: uuid.UUID) -> None: ...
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
        progress: RunProgress,
    ) -> None: ...
    async def update_run(self, run_id: uuid.UUID, progress: RunProgress) -> None: ...


@dataclass(frozen=True)
class _Step:
    index: int
    name: str


@dataclass(frozen=True)
class StepOutcome:
    output: dict[str, Any]
    llm_calls: int


STEPS: tuple[_Step, ...] = (
    _Step(0, "decompose_query"),
    _Step(1, "hybrid_retrieve"),
    _Step(2, "fact_verify"),
    _Step(3, "synthesize_answer"),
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
        await self.store.lock_run(run_id)
        try:
            return await self._execute(run_id)
        finally:
            await self.store.unlock_run(run_id)

    async def _execute(self, run_id: uuid.UUID) -> AgentOutcome:
        run = await self.store.get_run(run_id)
        if run is None:
            raise LookupError(f"no agent run {run_id}")
        if run.status == RunStatus.COMPLETED:
            return AgentOutcome(
                run_id, run.status, run.final_answer, run.total_llm_calls, run.saved_llm_calls
            )

        total = run.total_llm_calls
        replayed = 0
        state: dict[str, Any] = {}

        for step in STEPS:
            checkpoint = await self.store.get_completed_step(run_id, step.index)
            if checkpoint is not None:
                state.update(checkpoint.output)
                replayed += 1
                AGENT_STEPS.labels("replayed").inc()
                continue

            step_input = self._step_input(step, run, state)
            started = time.perf_counter()
            try:
                if self.fail_at_step == step.index:
                    raise RuntimeError(f"injected failure at step {step.index}")
                outcome = await self._run_step(step, run, state)
            except Exception as exc:
                AGENT_STEPS.labels("failed").inc()
                await self.store.save_step(
                    run_id,
                    step.index,
                    step.name,
                    step_input,
                    {"error": f"{type(exc).__name__}: {exc}"},
                    StepStatus.FAILED,
                    (time.perf_counter() - started) * 1000,
                    RunProgress(RunStatus.FAILED, None, total, replayed),
                )
                raise

            total += outcome.llm_calls
            await self.store.save_step(
                run_id,
                step.index,
                step.name,
                step_input,
                outcome.output,
                StepStatus.COMPLETED,
                (time.perf_counter() - started) * 1000,
                RunProgress(RunStatus.RUNNING, None, total, replayed),
            )
            AGENT_STEPS.labels("executed").inc()
            state.update(outcome.output)

        answer = state.get("answer")
        progress = RunProgress(RunStatus.COMPLETED, answer, total, replayed)
        await self.store.update_run(run_id, progress)
        return AgentOutcome(run_id, progress.status, answer, total, replayed)

    async def _run_step(self, step: _Step, run: RunRecord, state: dict[str, Any]) -> StepOutcome:
        if step.index == 0:
            return StepOutcome({"sub_queries": await decompose_query(self.llm, run.query)}, 1)
        if step.index == 1:
            ranked_lists = [
                await self.retrieve(run.tenant_id, sub_query) for sub_query in state["sub_queries"]
            ]
            contexts = multi_query_rrf(ranked_lists, top_k=self.fusion_k)
            return StepOutcome({"contexts": contexts}, 0)
        if not state["contexts"]:
            if step.index == 2:
                return StepOutcome({"verification": ""}, 0)
            return StepOutcome(
                {
                    "answer": "Not found in docs",
                    "confidence": 0.0,
                    "found": False,
                    "citations": [],
                },
                0,
            )
        if step.index == 2:
            return StepOutcome(
                {"verification": await verify_facts(self.llm, run.query, state["contexts"])}, 1
            )
        synthesis = await synthesize_answer(
            self.llm,
            run.query,
            state["contexts"],
            state.get("verification", ""),
        )
        return StepOutcome(
            {
                "answer": synthesis.answer,
                "confidence": synthesis.confidence,
                "found": synthesis.found,
                "citations": list(synthesis.citations),
            },
            1,
        )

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


def _run_update(run_id: uuid.UUID, progress: RunProgress) -> Update:
    return (
        update(AgentRun)
        .where(AgentRun.run_id == run_id)
        .values(
            status=progress.status,
            final_answer=progress.final_answer,
            total_llm_calls=progress.total_llm_calls,
            saved_llm_calls=progress.saved_llm_calls,
        )
    )


def _lock_key(run_id: uuid.UUID) -> int:
    return int.from_bytes(run_id.bytes[:8], "big", signed=True)


class PostgresCheckpointStore:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._lock_sessions: dict[uuid.UUID, AsyncSession] = {}

    async def lock_run(self, run_id: uuid.UUID) -> None:
        session = self._session_factory()
        acquired = await session.scalar(select(func.pg_try_advisory_lock(_lock_key(run_id))))
        if not acquired:
            await session.close()
            raise RunLocked(run_id)
        self._lock_sessions[run_id] = session

    async def unlock_run(self, run_id: uuid.UUID) -> None:
        session = self._lock_sessions.pop(run_id, None)
        if session is None:
            return
        await session.scalar(select(func.pg_advisory_unlock(_lock_key(run_id))))
        await session.close()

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
        progress: RunProgress,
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
            await session.execute(_run_update(run_id, progress))
            await session.commit()

    async def update_run(self, run_id: uuid.UUID, progress: RunProgress) -> None:
        async with self._session_factory() as session:
            await session.execute(_run_update(run_id, progress))
            await session.commit()


__all__ = [
    "STEPS",
    "AgentExecutor",
    "AgentOutcome",
    "CheckpointStore",
    "PostgresCheckpointStore",
    "RunLocked",
    "RunProgress",
    "RunRecord",
    "StepRecord",
]
