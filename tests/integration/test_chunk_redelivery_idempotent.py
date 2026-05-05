"""Verify that re-publishing the same chunk message is a no-op:
processed_chunk_indices still contains the chunk_index exactly once and
no extra tokens are inserted. This is the chunk-level Kafka redelivery
idempotency contract."""
import asyncio
import json
import time
from datetime import datetime, timezone

from libs.shared.messages import ExtractionRequest
from tests.integration._helpers import poll_status


async def test_chunk_redelivery_idempotent(services, db_conn, kafka_producer):
    doc_id = "t-chunk-redelivery"
    text = "John Smith works at Acme Corp in New York on April 1, 2026."

    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200
    run_id = r.json()["run_id"]

    status = await poll_status(services, doc_id, timeout=30.0)
    assert status["status"] == "DONE"
    original_token_count = status["total_tokens"]

    row = await db_conn.fetchrow(
        "SELECT total_chunks, processed_chunk_indices FROM documents WHERE document_id = $1",
        doc_id,
    )
    assert row["total_chunks"] == 1
    assert row["processed_chunk_indices"] == [0]

    # Re-publish chunk 0 directly. The NLP consumer will pick it up; the
    # chunk_index-in-processed-array check should make it a no-op.
    payload = ExtractionRequest(
        document_id=doc_id,
        run_id=run_id,
        chunk_index=0,
        start_char=0,
        text=text,
        published_at=datetime.now(timezone.utc),
    ).model_dump(mode="json")
    kafka_producer.produce(
        topic="extraction-requests",
        key=doc_id.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )
    kafka_producer.flush(5)

    # Give the consumer time to receive and skip the duplicate.
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        await asyncio.sleep(0.2)

    # State should be unchanged: same processed_chunk_indices, same token count.
    after = await db_conn.fetchrow(
        "SELECT processed_chunk_indices, total_tokens, status FROM documents WHERE document_id = $1",
        doc_id,
    )
    assert after["processed_chunk_indices"] == [0]
    assert after["total_tokens"] == original_token_count
    assert after["status"] == "DONE"

    n_tokens = await db_conn.fetchval(
        "SELECT COUNT(*) FROM tokens WHERE document_id = $1",
        doc_id,
    )
    assert n_tokens == original_token_count
