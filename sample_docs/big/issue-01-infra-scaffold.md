# 01 — Infra scaffold

Type: task
Status: done
Blocked by: —

## What

- `docker-compose.yml`: `api` (uvicorn), `worker`, `kafka` (KRaft, no ZooKeeper), `minio`, `postgres` (`pgvector/pgvector:pg16`). Health checks + `depends_on: condition: service_healthy`.
- `Dockerfile`: one image, two commands.
- `pyproject.toml`: Python 3.11+, FastAPI, uvicorn, pydantic v2, aiokafka, minio, SQLAlchemy[asyncio], asyncpg, pgvector, fastembed, pypdf, prometheus-client, pytest, pytest-asyncio.
- `.env.example`.
- `app/config.py`: pydantic Settings — `chunk_size=512`, `chunk_overlap=64`, Kafka brokers + topics (`rag.ingest.jobs`, `rag.ingest.dlq`), MinIO creds/bucket `raw-docs`, `embed_batch_size=32`, RRF `k=60`, candidate counts `20/15/5`, model names.

## Done when

`podman compose up -d --build` brings `postgres`, `kafka`, `minio`, and `api` healthy; `podman compose exec api python -c "from app.config import settings; print(settings)"` prints settings from `.env`; both Kafka topics exist after boot.

## Notes

Runtime is Podman (`podman compose`, provider `podman-compose`); files keep their standard names so plain Docker still works. The `worker` service is deliberately absent — it is added by 04, so the stack never crash-loops on a module that doesn't exist yet.

Create topics explicitly (the `kafka-init` one-shot) rather than relying on auto-create, so 04 can test DLQ delivery without a race.
