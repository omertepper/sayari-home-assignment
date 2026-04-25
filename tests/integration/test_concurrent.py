"""§4.6 concurrent: three docs in flight at once, no cross-contamination."""
import asyncio

import asyncpg

from tests.integration._helpers import asyncpg_url, poll_status


async def test_concurrent_documents(services, database_url):
    docs = [
        ("t-c1", "Alice Wong joined Globex Corporation in Tokyo in May 2025."),
        ("t-c2", "Carlos Diaz works for Initech in Madrid on January 2, 2026."),
        ("t-c3", "Diana Ross visited Hooli in San Francisco on July 4, 2024."),
    ]

    posts = await asyncio.gather(
        *(services.post("/process", json={"document_id": d, "text": t}) for d, t in docs)
    )
    for r in posts:
        assert r.status_code == 200

    statuses = await asyncio.gather(
        *(poll_status(services, d, timeout=45.0) for d, _ in docs)
    )
    for status in statuses:
        assert status["status"] == "DONE"
        assert status["total_tokens"] > 0
        assert status["classified_count"] == status["total_tokens"]

    # Each document's tokens are exclusively its own (no total_tokens drift
    # from another doc's extraction landing on the wrong manifest row).
    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        for doc_id, _ in docs:
            n_total = await conn.fetchval(
                "SELECT total_tokens FROM documents WHERE document_id = $1", doc_id
            )
            n_rows = await conn.fetchval(
                "SELECT COUNT(*) FROM tokens WHERE document_id = $1", doc_id
            )
            assert n_total == n_rows, (
                f"{doc_id}: documents.total_tokens={n_total} but tokens count={n_rows}"
            )
    finally:
        await conn.close()
