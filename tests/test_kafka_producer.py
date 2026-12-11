import asyncio
import uuid
from typing import Any, ClassVar

from app.api import documents
from app.worker import consumer


class _FakeProducer:
    instances: ClassVar[list["_FakeProducer"]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.started = 0
        self.sent: list[tuple[str, bytes]] = []
        _FakeProducer.instances.append(self)

    async def start(self) -> None:
        self.started += 1

    async def send_and_wait(self, topic: str, value: bytes) -> None:
        assert self.started == 1, "send before start hangs against real Kafka"
        self.sent.append((topic, value))


class _FakeSession:
    async def get(self, model: Any, key: Any) -> None:
        return None

    async def commit(self) -> None:
        return None


class _SessionContext:
    def __init__(self, session: _FakeSession) -> None:
        self._session = session

    async def __aenter__(self) -> _FakeSession:
        return self._session

    async def __aexit__(self, *exc: object) -> None:
        return None


def _reset(monkeypatch: Any, module: Any) -> None:
    _FakeProducer.instances.clear()
    monkeypatch.setattr(module, "AIOKafkaProducer", _FakeProducer)
    monkeypatch.setattr(module, "_producer", None)
    monkeypatch.setattr(module, "_producer_lock", asyncio.Lock())


async def test_publish_starts_one_producer_for_concurrent_uploads(
    monkeypatch: Any,
) -> None:
    _reset(monkeypatch, documents)

    await asyncio.gather(*(documents._publish({"n": str(index)}) for index in range(5)))

    assert len(_FakeProducer.instances) == 1
    assert _FakeProducer.instances[0].started == 1
    assert len(_FakeProducer.instances[0].sent) == 5


async def test_send_to_dlq_starts_one_producer(monkeypatch: Any) -> None:
    _reset(monkeypatch, consumer)
    monkeypatch.setattr(
        consumer, "session_factory", lambda: _SessionContext(_FakeSession())
    )

    await consumer.send_to_dlq(
        {"job_id": str(uuid.uuid4()), "document_id": str(uuid.uuid4())},
        ValueError("boom"),
    )

    assert len(_FakeProducer.instances) == 1
    assert _FakeProducer.instances[0].started == 1
    assert len(_FakeProducer.instances[0].sent) == 1
