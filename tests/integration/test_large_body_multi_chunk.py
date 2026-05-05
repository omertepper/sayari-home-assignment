"""Verify a large body splits into multiple chunks, all chunks are processed,
the document reaches DONE, and token offsets remain document-global so
text[start_char:end_char] still equals the token's surface form."""
from tests.integration._helpers import poll_status


# Three sentences with entities, separated by 1MB of filler each — guarantees
# each entity-bearing sentence lands in a different chunk under the default
# 800KB chunk size, so we exercise both multi-chunk processing AND global
# offset reconstitution from a non-trivial set of starting positions.
_SENTENCES = [
    "John Smith works at Acme Corp in New York on April 1, 2026.",
    "Mary Brown leads Globex in Tokyo as of May 2, 2026.",
    "Robert Jones joined Initech in London on June 3, 2026.",
]
_FILLER = "a" * 1_000_000  # no entities; just bytes
_BODY = ("\n" + _FILLER + "\n").join(_SENTENCES)


async def test_large_body_multi_chunk(services, db_conn):
    doc_id = "t-large-multi-chunk"

    r = await services.post(
        "/process", json={"document_id": doc_id, "text": _BODY}
    )
    assert r.status_code == 200, r.text

    status = await poll_status(services, doc_id, timeout=60.0)
    assert status["status"] == "DONE"
    assert status["total_tokens"] > 0
    assert status["classified_count"] == status["total_tokens"]

    # The doc should have been split into more than one chunk and all chunks
    # should be in processed_chunk_indices by the time it's DONE.
    row = await db_conn.fetchrow(
        "SELECT total_chunks, processed_chunk_indices FROM documents WHERE document_id = $1",
        doc_id,
    )
    assert row["total_chunks"] >= 2, (
        f"expected ≥2 chunks for a {len(_BODY)}-byte body, got {row['total_chunks']}"
    )
    assert sorted(row["processed_chunk_indices"]) == list(range(row["total_chunks"]))

    # Every token's (start_char, end_char) must still index into the ORIGINAL
    # body to recover the same surface form — proves chunk-local offsets were
    # remapped to document-global before persistence.
    tokens = await db_conn.fetch(
        "SELECT text, start_char, end_char FROM tokens WHERE document_id = $1",
        doc_id,
    )
    assert len(tokens) >= len(_SENTENCES)  # at least one entity per sentence
    for t in tokens:
        assert _BODY[t["start_char"]:t["end_char"]] == t["text"], (
            f"token offsets broken: {t['text']!r} at [{t['start_char']}:{t['end_char']}] "
            f"-> {_BODY[t['start_char']:t['end_char']]!r}"
        )
