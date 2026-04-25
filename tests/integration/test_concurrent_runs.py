"""Run-fencing under concurrent POST /process: when Run #2 starts while
Run #1's NLP is mid-extraction, the fence check + writes single-transaction
pattern in nlp_service/handler.py prevents Run #1's tokens from being
persisted with the now-stale run_id."""
from __future__ import annotations

import asyncio
import time as time_module

import asyncpg

from tests.integration._helpers import asyncpg_url, poll_status


async def test_old_run_tokens_not_persisted(services, monkeypatch, database_url):
    # Slow spaCy extraction enough to widen the race window: Run #1's NLP
    # gets through tx 1 (fence pass), then waits in spaCy while Run #2's API
    # UPSERT bumps current_run_id. Tx 2's re-check then drops Run #1.
    from services.nlp_service import handler as nlp_handler
    real_extract = nlp_handler.extract

    def _slow_extract(text):
        time_module.sleep(0.3)
        return real_extract(text)

    monkeypatch.setattr(nlp_handler, "extract", _slow_extract)

    doc_id = "t-concurrent-runs"
    text = "John Smith works at Acme Corp."

    r1, r2 = await asyncio.gather(
        services.post("/process", json={"document_id": doc_id, "text": text}),
        services.post("/process", json={"document_id": doc_id, "text": text}),
    )
    assert r1.status_code == 200, r1.text
    assert r2.status_code == 200, r2.text

    await poll_status(services, doc_id, timeout=30.0)

    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        current_run_id = await conn.fetchval(
            "SELECT current_run_id FROM documents WHERE document_id = $1",
            doc_id,
        )
        leaked = await conn.fetchval(
            "SELECT COUNT(*) FROM tokens WHERE document_id = $1 AND run_id != $2",
            doc_id,
            current_run_id,
        )
        assert leaked == 0, (
            f"expected no orphaned-run tokens once current run is DONE; "
            f"found {leaked} tokens with run_id != {current_run_id}"
        )
    finally:
        await conn.close()
