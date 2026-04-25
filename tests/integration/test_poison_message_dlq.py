"""A handler that persistently raises drives the message to DLQ after
MAX_HANDLER_ATTEMPTS, the offset is committed, and the consumer continues
to make progress on subsequent valid messages."""
from __future__ import annotations

import asyncio
import json
import time

from confluent_kafka import Consumer

from tests.integration._helpers import poll_status


async def test_poison_message_goes_to_dlq_after_max_attempts(
    services, monkeypatch, kafka_bootstrap
):
    from services.nlp_service import main as nlp_main

    poison_id = "t-poison"
    valid_id = "t-valid-after-poison"
    text = "John Smith works at Acme Corp."

    real_handle = nlp_main.handle

    async def conditional_fail(msg, session_factory, producer):
        if msg.document_id == poison_id:
            raise RuntimeError("simulated persistent handler failure")
        await real_handle(msg, session_factory, producer)

    monkeypatch.setattr(nlp_main, "handle", conditional_fail)

    r = await services.post(
        "/process", json={"document_id": poison_id, "text": text}
    )
    assert r.status_code == 200, r.text

    # 5 attempts × ~1s sleep + poll latency + handler runtime ≈ <10s.
    dlq_consumer = Consumer(
        {
            "bootstrap.servers": kafka_bootstrap,
            "group.id": f"test-dlq-reader-{int(time.time() * 1000)}",
            "auto.offset.reset": "earliest",
        }
    )
    dlq_consumer.subscribe(["extraction-requests-dlq"])
    try:
        found = None
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            kmsg = await asyncio.to_thread(dlq_consumer.poll, 1.0)
            if kmsg is None or kmsg.error():
                continue
            payload = json.loads(kmsg.value())
            if payload.get("document_id") == poison_id:
                found = payload
                break
        assert found is not None, "expected poison message in extraction-requests-dlq"
    finally:
        dlq_consumer.close()

    # Consumer must continue making progress: a valid doc submitted after
    # the poison one still reaches DONE.
    r = await services.post(
        "/process", json={"document_id": valid_id, "text": text}
    )
    assert r.status_code == 200, r.text
    await poll_status(services, valid_id, timeout=30.0)
