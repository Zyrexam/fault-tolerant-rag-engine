from fastapi import FastAPI

app = FastAPI(title="Fault-Tolerant RAG Engine")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
