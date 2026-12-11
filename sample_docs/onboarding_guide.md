# Onboarding guide

1. Copy `.env.example` to `.env`.
2. `docker compose up -d --build` starts Postgres, Kafka, MinIO, the API and the
   worker. The API listens on port 8000, MinIO on 9000 and the console on 9001.
3. Create a document with `curl -F tenant_id=acme -F file=@doc.pdf
   http://localhost:8000/v1/documents`.
4. Poll the job id until the status is COMPLETED.
5. Search with `POST /v1/search`.

If the stack is already running, only rebuild the service you changed.
