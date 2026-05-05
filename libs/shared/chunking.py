"""Body chunking for the API → Kafka path.

The body has to be fragmented because Kafka rejects messages above
`message.max.bytes` (1MB by default). 800KB UTF-8 leaves headroom for the
JSON envelope (key, partition_key, document_id, run_id, offsets, etc.) and
fits comfortably under default broker tuning.
"""

from collections.abc import Iterable


# Default 800KB UTF-8 per chunk — well under Kafka's 1MB cap with the JSON
# envelope (chunk_index, start_char, document_id, run_id, published_at) on top.
DEFAULT_MAX_BYTES = 800_000

# Boundary preference order: prefer paragraph breaks, fall back to sentence
# enders. The last item in the tuple wins if multiple appear in the snap zone.
_BOUNDARIES: tuple[str, ...] = ("\n\n", "\n", ". ", "! ", "? ")


def split_into_chunks(
    text: str, max_bytes: int = DEFAULT_MAX_BYTES
) -> list[tuple[int, str]]:
    """Split `text` into chunks of ≤max_bytes UTF-8 each, returning
    [(start_char, chunk_text), ...].

    Empty text yields one empty chunk so every document has at least one
    chunk to process — preserves the `total_chunks >= 1` invariant the NLP
    consumer relies on.

    Chunk ends snap to a paragraph/sentence boundary in the last 5% of the
    window. If no boundary is found, falls through to a hard byte-budget
    cut; some entity loss at chunk seams is accepted.
    """
    if not text:
        return [(0, "")]

    # UTF-8 is always ≥1 byte/char, so chars ≤ max_bytes is necessary but
    # not sufficient — verify the encoded size only after the cheap check
    # passes. Skips a full-text encode for the trivial ASCII-fits-in-one
    # case (the common path for small bodies).
    if len(text) <= max_bytes and len(text.encode("utf-8")) <= max_bytes:
        return [(0, text)]

    return list(_iter_chunks(text, max_bytes))


def _iter_chunks(text: str, max_bytes: int) -> Iterable[tuple[int, str]]:
    n = len(text)
    start = 0
    while start < n:
        end = _max_end_within_bytes(text, start, max_bytes, n)
        if end < n:
            end = _snap_to_boundary(text, start, end)
        yield start, text[start:end]
        start = end


def _max_end_within_bytes(text: str, start: int, max_bytes: int, n: int) -> int:
    """Largest `end` such that text[start:end] encodes to ≤ max_bytes."""
    cap = min(start + max_bytes, n)
    encoded = text[start:cap].encode("utf-8")
    if len(encoded) <= max_bytes:
        return cap
    # Truncate at the byte budget; `errors="ignore"` drops any incomplete
    # trailing UTF-8 sequence so we never return a partial codepoint.
    truncated = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return start + len(truncated)


def _snap_to_boundary(text: str, start: int, end: int) -> int:
    """Move `end` backward to the latest boundary in the trailing 5% of the
    window. Returns `end` unchanged if none is found."""
    snap_zone = max(1, (end - start) // 20)
    search_start = max(start + 1, end - snap_zone)
    for boundary in _BOUNDARIES:
        idx = text.rfind(boundary, search_start, end)
        if idx != -1:
            return idx + len(boundary)
    return end
