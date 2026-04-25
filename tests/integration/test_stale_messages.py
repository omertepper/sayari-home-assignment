"""§2.4 stale message fence: an old run_id classification update is dropped."""
import asyncio
import json
import time
from datetime import datetime, timezone
from uuid import UUID, uuid4

import asyncpg

from tests.integration._helpers import asyncpg_url, poll_status


_TEXT = "Apple Inc. and Bob Jones met in Berlin on March 5, 2026."

_CLASSIFIED_COUNT_SQL = """
    SELECT COUNT(*) FROM tokens
     WHERE document_id = $1 AND run_id = $2
       AND llm_classification IS NOT NULL
"""


async def _wait_extracted(client, doc_id: str, *, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = await client.get(f"/documents/{doc_id}/status")
        if r.status_code == 200 and r.json().get("total_tokens"):
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"extraction did not complete for {doc_id}")


async def test_stale_message_dropped(services, kafka_producer, database_url):
    doc_id = "t-stale"

    # Run #1: kick off processing and let extraction finish before we hijack.
    r1 = await services.post("/process", json={"document_id": doc_id, "text": _TEXT})
    assert r1.status_code == 200
    run_id_1 = UUID(r1.json()["run_id"])
    await _wait_extracted(services, doc_id)

    # Run #2 bumps current_run_id. We just need the flip to land in the DB.
    r2 = await services.post("/process", json={"document_id": doc_id, "text": _TEXT})
    assert r2.status_code == 200
    run_id_2 = UUID(r2.json()["run_id"])
    assert run_id_2 != run_id_1

    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        for _ in range(50):
            cur = await conn.fetchval(
                "SELECT current_run_id FROM documents WHERE document_id = $1", doc_id
            )
            if cur == run_id_2:
                break
            await asyncio.sleep(0.05)
        assert cur == run_id_2

        before = await conn.fetchval(_CLASSIFIED_COUNT_SQL, doc_id, run_id_1)
    finally:
        await conn.close()

    # Hand-craft a ClassificationRequest tagged with the OLD run_id.
    payload = {
        "document_id": doc_id,
        "run_id": str(run_id_1),
        "token_id": str(uuid4()),
        "text": "Apple Inc.",
        "nlp_label": "ORG",
        "sentence": _TEXT,
        "start_char": 0,
        "end_char": 10,
        "published_at": datetime.now(timezone.utc).isoformat(),
    }
    kafka_producer.produce(
        "classification-requests",
        key=doc_id.encode(),
        value=json.dumps(payload).encode(),
    )
    kafka_producer.flush(5)

    # Give the llm consumer time to pick it up and drop it.
    await asyncio.sleep(3.0)

    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        after = await conn.fetchval(_CLASSIFIED_COUNT_SQL, doc_id, run_id_1)
    finally:
        await conn.close()
    assert after == before, "stale message must not update any token row"

    # Run #2 still completes.
    final = await poll_status(services, doc_id, timeout=30.0)
    assert final["status"] == "DONE"
