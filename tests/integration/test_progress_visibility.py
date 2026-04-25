"""§4.6 Progress visibility: while classification is in flight, the status
endpoint exposes 0 < classified_count < total_tokens."""
from __future__ import annotations

import asyncio
import time


# Inline text with enough named entities to give a useful processing window
# under a 50ms-per-classification artificial delay.
_PROGRESS_TEXT = (
    "On April 1, 2025, John Smith met Sarah Lee in Paris. "
    "On May 5, 2025, Mary Johnson visited Acme Corp in Boston. "
    "On June 10, 2025, Robert Brown joined Globex Industries in San Francisco. "
    "On July 4, 2026, Linda Garcia spoke at Initech in Tokyo. "
    "On August 15, 2025, Michael Davis met Hooli executives in Berlin. "
    "On September 1, 2025, Emma Wilson presented at Pied Piper in Madrid."
)


async def test_partial_progress_visible(services, monkeypatch):
    from services.llm_service import openai_client

    async def _slow_classify(self, entity_text, sentence, nlp_label):
        await asyncio.sleep(0.05)
        return {
            "classification": "OTHER",
            "confidence": "high",
            "reasoning": "test",
            "input_tokens": 10,
            "output_tokens": 5,
        }

    monkeypatch.setattr(openai_client.LlmClient, "classify", _slow_classify)

    doc_id = "t-progress"
    r = await services.post(
        "/process", json={"document_id": doc_id, "text": _PROGRESS_TEXT}
    )
    assert r.status_code == 200, r.text

    frames: list[dict] = []
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        s = await services.get(f"/documents/{doc_id}/status")
        if s.status_code == 200:
            data = s.json()
            frames.append(data)
            if data.get("status") == "DONE":
                break
        await asyncio.sleep(0.02)

    partial = [
        f for f in frames
        if (f.get("total_tokens") or 0) > 0
        and 0 < (f.get("classified_count") or 0) < f["total_tokens"]
    ]
    assert partial, (
        "expected at least one frame with 0 < classified_count < total_tokens; "
        f"got {len(frames)} frames: "
        f"{[(f.get('classified_count'), f.get('total_tokens'), f.get('status')) for f in frames]}"
    )
