from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

UPLOADS = Counter("rag_uploads_total", "Upload API outcomes", ["outcome"])
WORKER = Counter("rag_worker_messages_total", "Ingestion worker outcomes", ["outcome"])
AGENT_STEPS = Counter("rag_agent_steps_total", "Agent step outcomes", ["outcome"])


def render() -> bytes:
    return generate_latest()


__all__ = ["AGENT_STEPS", "CONTENT_TYPE_LATEST", "UPLOADS", "WORKER", "render"]
