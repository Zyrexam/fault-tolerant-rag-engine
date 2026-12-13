import argparse
import asyncio
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import Document, DocumentChunk, DocumentStatus, IngestionJob
from app.db.session import init_db
from app.retrieval.hybrid import RetrievalResult, retrieve_hybrid, retrieve_vector
from app.retrieval.reranker import rerank
from app.worker.embedder import embed_documents, embed_query
from app.worker.parser import chunk_text, parse_to_text

ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = ROOT / "sample_docs"
REPORTS_DIR = ROOT / "reports"
TENANT = "bench"
TOP_K = 5

SOURCES = (
    "architecture_guide.md",
    "operations_runbook.txt",
    "billing_policy.md",
    "security_notes.txt",
    "product_faq.md",
    "release_notes.md",
    "incident_postmortem.md",
    "support_macros.txt",
    "sla_terms.md",
    "database_runbook.txt",
    "sales_playbook.md",
    "hr_policy.md",
    "api_changelog.md",
    "legal_notice.txt",
    "onboarding_guide.md",
    "troubleshooting_faq.txt",
    "oncall_handbook.pdf",
)

PDF_LINES = (
    "On-call handbook",
    "Page the ingestion owner when rag.ingest.dlq receives more than five",
    "messages in ten minutes.",
    "Escalation code ESC-911 reaches the platform lead.",
    "Never retry SKU-2291 by hand.",
)

GOLD: list[dict[str, Any]] = [
    {"id": "dlq-topic", "question": "Which Kafka topic receives poison messages?", "markers": ["rag.ingest.dlq"]},
    {"id": "retry-backoff", "question": "What retry backoff does the worker use?", "markers": ["1, 2, 4"]},
    {"id": "dedup-response", "question": "What does a duplicate upload return?", "markers": ["DEDUPLICATED"]},
    {"id": "chunk-size", "question": "How big are chunks and what is the overlap?", "markers": ["512 characters with 64"]},
    {"id": "timeout-code", "question": "Which timeout code sends a document to the DLQ?", "markers": ["ERR_504_TIMEOUT"]},
    {"id": "rrf-k", "question": "What RRF constant is used for fusion?", "markers": ["k = 60"]},
    {"id": "raw-storage", "question": "Where are raw uploaded files stored?", "markers": ["raw-docs"]},
    {"id": "escalate-sku", "question": "Which SKU must be escalated?", "markers": ["SKU-2291"]},
    {"id": "refund-window", "question": "How long is the refund window?", "markers": ["14 days"]},
    {"id": "team-price", "question": "How much is the Team plan?", "markers": ["$99"]},
    {"id": "dedup-cost", "question": "How is duplicate embedding spend avoided?", "markers": ["SHA-256"]},
    {"id": "failed-status", "question": "What status marks a document that failed permanently?", "markers": ["FAILED_DLQ"]},
    {"id": "pdf-escalation", "question": "What escalation code reaches the platform lead?", "markers": ["ESC-911"]},
    {"id": "pdf-paging", "question": "When should the ingestion owner be paged?", "markers": ["five messages in ten minutes"]},
    {"id": "refund-paraphrase", "question": "How long do customers have to get their money back?", "markers": ["14 days"]},
    {"id": "plan-paraphrase", "question": "Which plan allows fifty thousand files?", "markers": ["50,000"]},
    {"id": "retry-storm", "question": "Why was one document embedded 41 times?", "markers": ["41 times"]},
    {"id": "embedding-progress", "question": "How do I check whether my upload finished embedding?", "markers": ["job_id"]},
    {"id": "dlq-alert", "question": "What should fire when poison messages pile up?", "markers": ["five messages in ten minutes"]},
    {"id": "accepted-types", "question": "Which formats can I upload?", "markers": ["plain text"]},
    {"id": "cross-tenant", "question": "Can one customer see another customer's chunks?", "markers": ["tenant B"]},
    {"id": "offset-order", "question": "Where is the Kafka offset committed?", "markers": ["database transaction", "Postgres commit"]},
    {"id": "invoice-prefix", "question": "What is the invoice prefix?", "markers": ["INV-"]},
    {"id": "sla-credit", "question": "What service credit applies below 99.9% availability?", "markers": ["10%"]},
    {"id": "pool-size", "question": "How large is the database connection pool?", "markers": ["20 per process"]},
    {"id": "annual-discount", "question": "What discount applies for annual prepayment?", "markers": ["12%"]},
    {"id": "parental-leave", "question": "How many parental leave weeks are paid?", "markers": ["16 weeks"]},
    {"id": "replaced-query", "question": "Which endpoint replaced /query?", "markers": ["/v1/search"]},
    {"id": "eu-residency", "question": "Where is European customer data stored?", "markers": ["eu-west-1"]},
    {"id": "minio-console", "question": "Which port is the MinIO console on?", "markers": ["9001"]},
    {"id": "dimension-error", "question": "What does E-2048 mean?", "markers": ["vector dimension mismatch"]},
    {"id": "retention", "question": "How long are documents kept after account deletion?", "markers": ["30 days"]},
]


def _write_pdf(path: Path) -> None:
    content = "BT /F1 10 Tf 72 720 Td " + " ".join(
        f"({line}) Tj 0 -14 Td" for line in PDF_LINES
    ) + " ET"
    objects = [
        "<< /Type /Catalog /Pages 2 0 R >>",
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792]"
        " /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
        f"<< /Length {len(content)} >>\nstream\n{content}\nendstream",
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out = "%PDF-1.4\n"
    offsets: list[int] = []
    for index, obj in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f"{index} 0 obj\n{obj}\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n"
    for offset in offsets:
        out += f"{offset:010d} 00000 n \n"
    out += (
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
        f"startxref\n{xref}\n%%EOF\n"
    )
    path.write_bytes(out.encode("latin-1"))


def _load_corpus(sources: tuple[str, ...] = SOURCES) -> list[tuple[str, str, list[str]]]:
    _write_pdf(SAMPLE_DIR / "oncall_handbook.pdf")
    corpus: list[tuple[str, str, list[str]]] = []
    for name in sources:
        data = (SAMPLE_DIR / name).read_bytes()
        text = parse_to_text(data, name)
        corpus.append((name, text, chunk_text(text)))
    return corpus


async def _make_engine() -> tuple[AsyncEngine, AsyncEngine, str]:
    base = make_url(
        os.environ.get(
            "TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag"
        )
    )
    name = f"bench_{uuid.uuid4().hex[:8]}"
    admin = create_async_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        async with admin.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{name}"'))
    except Exception as exc:
        await admin.dispose()
        raise SystemExit(
            f"Postgres unavailable at {base.render_as_string()}: {exc}"
        ) from exc
    engine = create_async_engine(base.set(database=name))
    await init_db(engine)
    return engine, admin, name


async def _store(
    engine: AsyncEngine, corpus: list[tuple[str, str, list[str]]]
) -> int:
    total = 0
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        for name, text, chunks in corpus:
            vectors = await asyncio.to_thread(embed_documents, chunks)
            document = Document(
                tenant_id=TENANT,
                content_sha256=hashlib.sha256(text.encode()).hexdigest(),
                filename=name,
                minio_object_key=f"{TENANT}/{name}",
                status=DocumentStatus.COMPLETED,
                chunk_count=len(chunks),
            )
            session.add(document)
            await session.flush()
            session.add(IngestionJob(document_id=document.id))
            session.add_all(
                DocumentChunk(
                    document_id=document.id,
                    tenant_id=TENANT,
                    chunk_index=index,
                    content=content,
                    embedding=vector,
                )
                for index, (content, vector) in enumerate(
                    zip(chunks, vectors, strict=True)
                )
            )
            total += len(chunks)
        await session.commit()
    return total


def _first_relevant(results: list[RetrievalResult], markers: list[str]) -> int | None:
    for rank, result in enumerate(results, start=1):
        if any(marker in result["content"] for marker in markers):
            return rank
    return None


async def _evaluate(engine: AsyncEngine, mode: str) -> dict[str, Any]:
    hits = 0
    reciprocal = 0.0
    ranks: list[int | None] = []
    details: list[dict[str, Any]] = []
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        for case in GOLD:
            embedding = await asyncio.to_thread(embed_query, case["question"])
            if mode == "vector":
                results = await retrieve_vector(
                    session, embedding, tenant_id=TENANT, limit=TOP_K
                )
            elif mode == "vector_rerank":
                candidates = await retrieve_vector(
                    session, embedding, tenant_id=TENANT, limit=settings.candidate_k
                )
                results = await rerank(case["question"], candidates, top_k=TOP_K)
            elif mode == "hybrid":
                results = (
                    await retrieve_hybrid(
                        session, embedding, case["question"], tenant_id=TENANT
                    )
                )[:TOP_K]
            elif mode == "hybrid_rerank":
                fused = await retrieve_hybrid(
                    session, embedding, case["question"], tenant_id=TENANT
                )
                results = await rerank(case["question"], fused, top_k=TOP_K)
            else:
                raise SystemExit(f"unknown mode {mode}")
            rank = _first_relevant(results, case["markers"])
            ranks.append(rank)
            hits += rank is not None
            reciprocal += 1.0 / rank if rank else 0.0
            details.append({"id": case["id"], "rank": rank})
    return {
        "recall@1": round(sum(1 for r in ranks if r and r <= 1) / len(GOLD), 4),
        "recall@3": round(sum(1 for r in ranks if r and r <= 3) / len(GOLD), 4),
        "recall@5": round(hits / len(GOLD), 4),
        "mrr": round(reciprocal / len(GOLD), 4),
        "details": details,
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--modes",
        nargs="+",
        default=["vector", "hybrid", "vector_rerank", "hybrid_rerank"],
    )
    args = parser.parse_args()

    corpus = _load_corpus()
    engine, admin, name = await _make_engine()
    try:
        chunk_count = await _store(engine, corpus)
        results = {}
        for mode in args.modes:
            print(f"running {mode} ...")
            results[mode] = await _evaluate(engine, mode)
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        await admin.dispose()

    print()
    print(f"corpus: {len(corpus)} documents, {chunk_count} chunks")
    print(f"embed : {settings.embed_model}")
    print(f"rerank: {settings.rerank_model}")
    print(f"questions: {len(GOLD)}")
    print()
    print(f"{'mode':<16}{'R@1':>7}{'R@3':>7}{'R@5':>7}{'MRR':>8}")
    for mode, scores in results.items():
        print(
            f"{mode:<16}{scores['recall@1']:>7}{scores['recall@3']:>7}"
            f"{scores['recall@5']:>7}{scores['mrr']:>8}"
        )

    REPORTS_DIR.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report_path = REPORTS_DIR / f"eval_retrieval_{stamp}.json"
    report_path.write_text(
        json.dumps(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "corpus": {
                    "documents": [name for name, _, _ in corpus],
                    "chunks": chunk_count,
                    "embed_model": settings.embed_model,
                    "rerank_model": settings.rerank_model,
                },
                "questions": len(GOLD),
                "modes": results,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"\nreport: {report_path.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())
