from typing import Self

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

FTS_LANGUAGE = "english"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    chunk_size: int = 512
    chunk_overlap: int = 64
    embed_batch_size: int = 32
    embed_model: str = "BAAI/bge-small-en-v1.5"
    embed_dim: int = 384
    rerank_model: str = "Xenova/ms-marco-MiniLM-L-6-v2"

    postgres_dsn: str = "postgresql+asyncpg://rag:rag@postgres:5432/rag"

    kafka_bootstrap: str = "kafka:9092"
    kafka_ingest_topic: str = "rag.ingest.jobs"
    kafka_dlq_topic: str = "rag.ingest.dlq"
    kafka_group_id: str = "rag-ingest-workers"

    minio_endpoint: str = "minio:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"  # noqa: S105
    minio_bucket: str = "raw-docs"
    minio_secure: bool = False

    agent_llm: str = ""
    agent_llm_base_url: str = ""
    agent_llm_model: str = ""
    agent_llm_api_key: str = ""

    api_key: str = ""

    rrf_k: int = 60
    candidate_k: int = 20
    fusion_k: int = 15
    top_k: int = 5
    # A result passes the gate when either signal is strong: rerank is a
    # cross-encoder over question+chunk, vector is cosine only.
    # Cross-encoder logit. On sample_docs the 10 unrelated questions stay at or
    # below -10.01 while the weakest gold question scores -9.82.
    min_rerank_score: float = -9.9
    # Cosine similarity. On sample_docs the 10 unrelated questions top out at
    # 0.52 while the 10 gold questions score at least 0.61.
    min_vector_score: float = 0.57

    @model_validator(mode="after")
    def _overlap_within_chunk(self) -> Self:
        if self.chunk_overlap >= self.chunk_size:
            raise ValueError("chunk_overlap must be smaller than chunk_size")
        return self


settings = Settings()
