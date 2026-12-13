## Quickstart

### 1. Start Infrastructure & Workers
```bash
git clone https://github.com
cd fault-tolerant-rag-engine
cp .env.example .env
docker compose up -d --build
```

### 2. Ingest a Document & Verify Deduplication
```bash
# First upload: Queued to Kafka -> Embedded -> Stored in pgvector
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=acme-corp" \
  -F "file=@sample_docs/architecture_guide.pdf"

# Re-uploading the exact same file: Instant deduplication (\$0 compute)
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=acme-corp" \
  -F "file=@sample_docs/architecture_guide.pdf"
```

### 3. Run Hybrid Search vs. Vector-Only Search
```bash
curl -X POST http://localhost:8000/v1/search \
  -H "Content-Type: application/json" \
  -d '{"tenant_id": "acme-corp", "query": "How does Kafka DLQ handle ERR_504?", "mode": "hybrid", "top_k": 5}'
```

---

