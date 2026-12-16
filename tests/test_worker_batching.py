from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.config import settings
from app.db.models import Document
from app.worker import consumer

# 6001 rows x 6 columns = 36006 bind parameters, above asyncpg's 32767 limit.
ROW_COUNT = 6001


async def test_chunk_insert_handles_more_than_asyncpg_bind_limit(db: AsyncEngine) -> None:
    factory = async_sessionmaker(db, expire_on_commit=False)
    async with factory() as session:
        document = Document(
            tenant_id="acme",
            content_sha256="a" * 64,
            filename="large.txt",
            minio_object_key="acme/large.txt",
        )
        session.add(document)
        await session.flush()

        embedding = [0.1] * settings.embed_dim
        rows: list[dict[str, Any]] = [
            {
                "document_id": document.id,
                "tenant_id": "acme",
                "chunk_index": index,
                "content": f"chunk {index}",
                "embedding": embedding,
            }
            for index in range(ROW_COUNT)
        ]
        await consumer._insert_chunks(session, rows)
        await session.commit()

    async with factory() as session:
        total, unique = (
            await session.execute(
                text(
                    "SELECT count(*), count(DISTINCT chunk_index)"
                    " FROM document_chunks WHERE document_id = :document_id"
                ),
                {"document_id": document.id},
            )
        ).one()
    assert total == ROW_COUNT
    assert unique == ROW_COUNT
