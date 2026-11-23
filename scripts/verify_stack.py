"""Proves the running stack matches the schema contract."""

import asyncio
import os
import urllib.request

import asyncpg

DSN = os.environ.get("CHECK_DSN", "postgresql://rag:rag@127.0.0.1:5432/rag")
HEALTH_URL = os.environ.get("CHECK_API", "http://127.0.0.1:8000/healthz")
TABLES = {"documents", "ingestion_jobs", "document_chunks", "agent_runs", "agent_steps"}
INDEXES = {
    "ix_chunks_embedding_hnsw": "hnsw",
    "ix_chunks_search_tsv_gin": "gin",
}


async def check_database() -> list[str]:
    problems: list[str] = []
    conn = await asyncpg.connect(DSN)
    try:
        tables = {
            row["tablename"]
            for row in await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname='public'")
        }
        indexes = {
            row["indexname"]: row["indexdef"]
            for row in await conn.fetch(
                "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='public'"
            )
        }
    finally:
        await conn.close()

    missing = TABLES - tables
    if missing:
        problems.append(f"missing tables: {sorted(missing)}")
    for name, method in INDEXES.items():
        if method not in indexes.get(name, ""):
            problems.append(f"missing or wrong index: {name}")
    return problems


def check_health() -> list[str]:
    try:
        with urllib.request.urlopen(HEALTH_URL, timeout=5) as response:  # noqa: S310
            if response.status != 200:
                return [f"healthz returned {response.status}"]
    except OSError as exc:
        return [f"healthz unreachable: {exc}"]
    return []


def main() -> int:
    problems = asyncio.run(check_database()) + check_health()
    for problem in problems:
        print(f"FAIL {problem}")
    if problems:
        return 1
    print(f"PASS {len(TABLES)} tables, {' + '.join(INDEXES)}, /healthz 200")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
