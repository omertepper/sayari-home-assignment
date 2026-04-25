"""Wall-clock test for batched-parallel LLM classification.

Proves the consumer parallelizes classify calls within a batch, instead of
serializing them. Inline document with ~25 named entities; 50ms artificial
delay per classify; assertion is well under serial baseline."""
from __future__ import annotations

import asyncio
import time

from tests.integration._helpers import poll_status


# ~25 entities (PERSON, ORG, GPE, DATE) — large enough to exercise the
# default LLM_BATCH_SIZE=20 path but not so large that test wall-time grows.
_TEXT = (
    "On April 1, 2025, John Smith met Sarah Lee in Paris. "
    "On May 5, 2025, Mary Johnson visited Acme Corp in Boston. "
    "On June 10, 2025, Robert Brown joined Globex Industries in San Francisco. "
    "On July 4, 2026, Linda Garcia spoke at Initech in Tokyo. "
    "On August 15, 2025, Michael Davis met Hooli executives in Berlin. "
    "On September 1, 2025, Emma Wilson presented at Pied Piper in Madrid."
)

# 200ms per classify — large enough that the per-batch parallel speedup
# dominates the fixed test overhead (kafka/relay/spaCy startup). With 50ms,
# the overhead drowns out the signal.
_CLASSIFY_DELAY_S = 0.2


async def test_batched_classify_is_parallel(services, monkeypatch):
    from services.llm_service import openai_client

    async def _slow_classify(self, entity_text, sentence, nlp_label):
        await asyncio.sleep(_CLASSIFY_DELAY_S)
        return {
            "classification": "OTHER",
            "confidence": "high",
            "reasoning": "test",
            "input_tokens": 10,
            "output_tokens": 5,
        }

    monkeypatch.setattr(openai_client.LlmClient, "classify", _slow_classify)

    doc_id = "t-concurrency"
    started = time.monotonic()
    r = await services.post("/process", json={"document_id": doc_id, "text": _TEXT})
    assert r.status_code == 200, r.text

    status = await poll_status(services, doc_id, timeout=30.0)
    elapsed = time.monotonic() - started
    n_entities = status["total_tokens"]

    # Serial baseline: classify is invoked once per entity, each takes
    # _CLASSIFY_DELAY_S. Batched parallel should run all entities in a batch
    # concurrently, so wall-time scales with ceil(n_entities / LLM_BATCH_SIZE)
    # rather than n_entities. With 24 entities at 200ms each, serial = 4.8s;
    # batched (2 batches × ~200ms parallel) plus fixed kafka/relay/spaCy
    # overhead lands around 2-3s on a healthy local box.
    #
    # Threshold = serial / 2 + 0.5s headroom: passes batched comfortably,
    # fails decisively if the consumer regresses to one-at-a-time. Loosen
    # the additive headroom if it flakes on a busy CI runner.
    serial_baseline = n_entities * _CLASSIFY_DELAY_S
    threshold = serial_baseline / 2 + 0.5
    assert elapsed < threshold, (
        f"elapsed {elapsed:.2f}s vs threshold {threshold:.2f}s "
        f"(serial baseline {serial_baseline:.2f}s, n_entities={n_entities})"
    )
