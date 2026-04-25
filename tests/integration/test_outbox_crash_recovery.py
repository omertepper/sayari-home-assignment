"""Outbox relay crash recovery: if _mark_published raises after a successful
produce, the message has already reached Kafka and the document still
progresses to DONE. The unmarked row sits with claimed_at NOT NULL until the
stale-claim timeout elapses, at which point a future relay iteration would
re-publish (duplicate Kafka delivery, handled idempotently downstream)."""
from __future__ import annotations

from tests.integration._helpers import poll_status


async def test_mark_published_crash_does_not_block_progress(services, monkeypatch):
    from libs.shared import outbox

    real_mark = outbox._mark_published
    call_count = {"n": 0, "raised": 0}

    async def flaky_mark(session, event_id):
        call_count["n"] += 1
        if call_count["raised"] == 0:
            call_count["raised"] += 1
            raise RuntimeError("simulated crash between produce and mark_published")
        await real_mark(session, event_id)

    monkeypatch.setattr(outbox, "_mark_published", flaky_mark)

    doc_id = "t-outbox-crash"
    text = "John Smith works at Acme Corp."
    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200, r.text

    # The first outbox row's mark fails; the message was already produced
    # to Kafka before the failure, so NLP receives it, classifications are
    # enqueued+published normally (subsequent marks succeed), and the
    # document still reaches DONE.
    await poll_status(services, doc_id, timeout=30.0)

    assert call_count["raised"] == 1, "expected one simulated crash to occur"
    assert call_count["n"] >= 2, (
        "expected at least one successful mark after the simulated crash"
    )
