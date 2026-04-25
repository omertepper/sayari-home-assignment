"""§4.6 happy path: POST /process, poll until DONE, validate state shape."""
import asyncpg

from tests.integration._helpers import asyncpg_url, poll_status


async def test_happy_path(services, database_url):
    doc_id = "t-happy"
    text = "John Smith works at Acme Corp in New York on April 1, 2026."

    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200, r.text

    status = await poll_status(services, doc_id, timeout=30.0)

    assert status["status"] == "DONE"
    assert status["total_tokens"] > 0
    assert status["classified_count"] == status["total_tokens"]

    durations = status["durations"]
    assert durations["nlp_seconds"] > 0
    assert durations["llm_seconds"] > 0
    assert durations["total_seconds"] > 0
    # Loose ceiling on NLP time: bulk insert + bulk outbox enqueue should
    # finish well under 2s for the small happy-path text. Generous to avoid
    # CI flakes; the change is ~10x faster on the insert phase.
    assert durations["nlp_seconds"] < 2.0, (
        f"NLP duration {durations['nlp_seconds']}s exceeded 2s budget"
    )

    ts = status["timestamps"]
    assert ts["nlp_started_at"] <= ts["nlp_ended_at"]
    assert ts["nlp_ended_at"] <= ts["llm_started_at"]
    assert ts["llm_started_at"] <= ts["llm_ended_at"]

    # The tokens endpoint returns the same count and every row is classified.
    tokens_resp = await services.get(f"/documents/{doc_id}/tokens", params={"limit": 500})
    assert tokens_resp.status_code == 200
    body = tokens_resp.json()
    assert body["total"] == status["total_tokens"]
    classified = [t for t in body["items"] if t["llm_classification"] is not None]
    assert len(classified) == status["total_tokens"]

    # Sanity-check directly against the DB.
    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        n = await conn.fetchval(
            "SELECT COUNT(*) FROM tokens WHERE document_id = $1 AND llm_classification IS NOT NULL",
            doc_id,
        )
        assert n == status["total_tokens"]
    finally:
        await conn.close()
