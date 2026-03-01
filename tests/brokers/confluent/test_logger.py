import logging

import pytest

from faststream.confluent import KafkaBroker
from faststream.confluent.helpers.client import AsyncConfluentProducer

from .basic import ConfluentTestcaseConfig


@pytest.mark.connected()
@pytest.mark.confluent()
class TestLogger(ConfluentTestcaseConfig):
    """A class to represent a test Kafka broker."""

    @pytest.mark.asyncio()
    async def test_custom_logger(self, queue: str) -> None:
        test_logger = logging.getLogger("test_logger")
        broker = self.get_broker(logger=test_logger)

        args, kwargs = self.get_subscriber_params(queue)

        @broker.subscriber(*args, **kwargs)
        def subscriber(m) -> None: ...

        await broker.start()

        for sub in broker.subscribers:
            consumer_logger = sub.consumer.logger_state.logger.logger
            assert consumer_logger == test_logger

        await broker.stop()


@pytest.mark.confluent()
@pytest.mark.asyncio()
async def test_manual_logger_is_passed_to_native_clients(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import faststream.confluent.helpers.admin as admin_mod
    import faststream.confluent.helpers.client as client_mod

    captured: dict[str, object | None] = {}

    class StubProducer:
        def __init__(self, config: object, logger: object | None = None) -> None:
            captured["producer_logger"] = logger
            self.config = config

        def poll(self, timeout: float = 0.0) -> None:
            return None

        def flush(self) -> None:
            return None

        def list_topics(self, timeout: float = 5.0) -> dict[str, bool]:
            return {"ok": True}

        def produce(self, topic: str, **kwargs: object) -> None:
            return None

    class StubAdminClient:
        def __init__(self, config: object, logger: object | None = None) -> None:
            captured["admin_logger"] = logger
            self.config = config

        def create_topics(self, topics: object) -> dict[str, object]:
            return {}

    async def fake_poll_loop(self: AsyncConfluentProducer) -> None:
        return None

    monkeypatch.setattr(client_mod, "Producer", StubProducer)
    monkeypatch.setattr(admin_mod, "AdminClient", StubAdminClient)
    monkeypatch.setattr(AsyncConfluentProducer, "_poll_loop", fake_poll_loop)

    test_logger = logging.getLogger("faststream.issue2691")
    broker = KafkaBroker(logger=test_logger)

    try:
        await broker.connect()
    finally:
        await broker.stop()

    assert captured["producer_logger"] is test_logger
    assert captured["admin_logger"] is test_logger
