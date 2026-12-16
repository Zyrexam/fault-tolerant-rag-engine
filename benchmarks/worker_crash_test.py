"""Real worker crash test: upload a large document, docker kill the worker
mid-job, restart it, then check status, chunk count and duplicates.

Leaves the uploaded documents in place: it never deletes data or volumes.
Usage: python benchmarks/worker_crash_test.py [--runs 3] [--size-mb 0.1]
"""

import argparse
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import httpx

# This benchmark shells out to docker and interpolates UUIDs returned by our own API.
# ruff: noqa: S603, S607, S608

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.worker.parser import chunk_text  # noqa: E402

API = "http://127.0.0.1:8000"
REPORTS = ROOT / "reports"
COMPLETION_TIMEOUT_S = 900
START_TIMEOUT_S = 300
POLL_S = 0.5
PROJECT = os.environ.get("COMPOSE_PROJECT_NAME") or ROOT.name.lower().replace("_", "-")


class RunLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.lines: list[str] = []

    def __call__(self, message: str) -> None:
        stamp = datetime.now(UTC).strftime("%H:%M:%S")
        line = f"[{stamp}] {message}"
        print(line, flush=True)
        self.lines.append(line)
        self.path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def container_for(service: str) -> str:
    name = docker(
        "ps",
        "-a",
        "--filter",
        f"label=com.docker.compose.project={PROJECT}",
        "--filter",
        f"label=com.docker.compose.service={service}",
        "--format",
        "{{.Names}}",
    )
    if not name:
        raise RuntimeError(f"no container for compose service {service} in project {PROJECT}")
    return name.splitlines()[0]


def psql(container: str, sql: str) -> str:
    return docker(
        "exec",
        "-e",
        f"SQL={sql}",
        container,
        "bash",
        "-lc",
        'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$SQL"',
    )


def job_status(job_id: str) -> dict[str, object]:
    with httpx.Client(timeout=60) as client:
        response = client.get(f"{API}/v1/documents/{job_id}")
    response.raise_for_status()
    body: dict[str, object] = response.json()
    return body


def wait_for(predicate: Callable[[], bool], timeout: float, description: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(POLL_S)
    raise TimeoutError(f"timed out after {timeout}s waiting for {description}")


def one_run(run_number: int, size_mb: int, log: RunLog) -> bool:
    worker = container_for("worker")
    postgres = container_for("postgres")
    tenant = f"crash-test-{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}-{run_number}"
    nonce = uuid.uuid4().hex
    line = f"{nonce} line %05d: retry, dedup and checkpoint must survive a kill.\n"
    text = "".join(
        line % index for index in range(int(size_mb * 1024 * 1024) // len(line % 0))
    )
    expected_chunks = len(chunk_text(text))
    filename = f"crash_{nonce}.txt"

    log(f"run {run_number}: tenant={tenant} bytes={len(text)} expected_chunks={expected_chunks}")
    with httpx.Client(timeout=300) as client:
        response = client.post(
            f"{API}/v1/documents",
            data={"tenant_id": tenant},
            files={"file": (filename, text.encode(), "text/plain")},
        )
    response.raise_for_status()
    upload = response.json()
    job_id, document_id = str(upload["job_id"]), str(upload["document_id"])
    log(f"run {run_number}: uploaded job_id={job_id} document_id={document_id}")

    wait_for(
        lambda: job_status(job_id).get("status") == "PROCESSING",
        START_TIMEOUT_S,
        "the worker to start the job",
    )
    time.sleep(1.0)
    status = job_status(job_id)
    chunks_before = psql(
        postgres,
        f"select count(*) from document_chunks where document_id = '{document_id}'",
    ).strip()
    db_status_before = psql(
        postgres, f"select status from documents where id = '{document_id}'"
    ).strip()
    if status.get("status") != "PROCESSING" or db_status_before != "PROCESSING":
        log(
            f"run {run_number}: FAIL kill window missed "
            f"status={status.get('status')} db={db_status_before}"
        )
        return False
    log(
        f"run {run_number}: proof before kill status=PROCESSING db=PROCESSING "
        f"chunks={chunks_before} "
        f"attempt_count={status.get('attempt_count')}"
    )

    docker("kill", worker)
    exit_code = docker("inspect", "-f", "{{.State.ExitCode}}", worker)
    log(f"run {run_number}: docker kill {worker} -> exit_code={exit_code}")
    if exit_code != "137":
        log(f"run {run_number}: FAIL expected exit_code=137 after the kill")
        docker("start", worker)
        return False
    post_kill_status = psql(
        postgres, f"select status from documents where id = '{document_id}'"
    ).strip()
    post_kill_chunks = psql(
        postgres,
        f"select count(*) from document_chunks where document_id = '{document_id}'",
    ).strip()
    log(
        f"run {run_number}: proof after kill db_status={post_kill_status} chunks={post_kill_chunks}"
    )
    if post_kill_status != "PROCESSING" or post_kill_chunks != "0":
        log(f"run {run_number}: FAIL the job was not mid-flight at the kill")
        docker("start", worker)
        return False

    docker("start", worker)
    log(f"run {run_number}: restarted {worker}")
    wait_for(
        lambda: docker("inspect", "-f", "{{.State.Running}}", worker) == "true",
        60,
        "the worker container to run again",
    )

    started = time.monotonic()
    final: dict[str, object] = {}

    def finished() -> bool:
        nonlocal final
        final = job_status(job_id)
        return final.get("status") in {"COMPLETED", "FAILED_DLQ"}

    wait_for(finished, COMPLETION_TIMEOUT_S, "the replayed job to finish")
    elapsed = round(time.monotonic() - started, 1)
    total, unique = psql(
        postgres,
        "select count(*), count(distinct chunk_index) from document_chunks"
        f" where document_id = '{document_id}'",
    ).strip().split("|")
    doc_chunk_count = psql(
        postgres, f"select chunk_count from documents where id = '{document_id}'"
    ).strip()
    log(
        f"run {run_number}: final status={final.get('status')} "
        f"attempt_count={final.get('attempt_count')} "
        f"api_chunk_count={final.get('chunk_count')} doc_chunk_count={doc_chunk_count} "
        f"rows={total} distinct_indexes={unique} "
        f"duplicate_indexes={int(total) - int(unique)} "
        f"expected={expected_chunks} replay_s={elapsed}"
    )
    ok = (
        final.get("status") == "COMPLETED"
        and int(str(doc_chunk_count)) == expected_chunks
        and total == unique == str(expected_chunks)
        and int(str(final.get("attempt_count", 0))) >= 2
    )
    log(f"run {run_number}: {'PASS' if ok else 'FAIL'}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--size-mb", type=float, default=0.1)
    args = parser.parse_args()

    REPORTS.mkdir(exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    log = RunLog(REPORTS / f"worker_crash_test_{stamp}.log")
    log(f"worker crash test: runs={args.runs} size_mb={args.size_mb}")
    results = [one_run(number, args.size_mb, log) for number in range(1, args.runs + 1)]
    log(f"summary: {sum(results)}/{len(results)} runs passed; log={log.path}")
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
