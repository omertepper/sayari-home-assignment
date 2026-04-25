---
sent_by: user
phase: part-4 / refactor
---

Refactor llm-service: batch parallel classify + bulk persist + watermark commit

Why

services/llm_service/main.py:64-86 processes messages serially. Each OpenAI call is ~500ms of pure I/O wait, so a 600-token demo takes ~5 min. The fix is a textbook Kafka consumer pattern: read–process–commit per batch — parallel classify, one DB transaction for the whole batch, one Kafka watermark commit per partition. Same correctness story, dramatically less work per item, and the DB stays single-writer per document.

Conventions

- All 11 existing tests must still pass.
- libs/shared/kafka.py may be extended (small, focused change) to support offset-based commit.
- Don't touch libs/shared/outbox.py, the api/nlp services, docker-compose, or the Makefile.

Architecture

Four phases per loop iteration:

1. Fill batch. Block on poll until first message; then wait up to LLM_BATCH_TIMEOUT_MS for more messages or until LLM_BATCH_SIZE is reached. Schema-validation failures go to DLQ + commit inline; they never enter the batch.
2. Parallel classify. asyncio.gather over classify_only(msg) — fence check + OpenAI call only. No DB writes. Returns stale | classified+result | error+exc.
3. Bulk persist (one DB transaction). For all items that classified successfully:
  - START_LLM_SQL via executemany over the unique (document_id, run_id) pairs in the batch.
  - UPDATE_TOKEN_SQL via executemany over per-item params (existing single-row SQL — no SQL changes needed).
  - DONE_TRANSITION_SQL per unique document_id in the batch (typically 1–3 calls). Capture RETURNING rows for the existing done-transition log line.
4. Watermark commit. One consumer.commit(offsets=[...]) call: highest offset+1 per partition, covering every message in the batch (classified, stale, error — see "On error" below).

On error (anything in classify or persist): do NOT commit. The whole batch redelivers on the next poll. Idempotency handles duplicates: stale messages drop again, already-classified rows hit WHERE llm_classification IS NULL and become no-op UPDATEs, errored items retry classify.

Changes

#1 — libs/shared/config.py: batching knobs

Add to LlmSettings:

llm_batch_size: int = 20
llm_batch_timeout_ms: int = 200

Add both to .env.example with one-line comments.

#2 — libs/shared/kafka.py: extend AsyncConsumer.commit for offset-based commit

async def commit(
    self,
    message: Message | None = None,
    offsets: list[TopicPartition] | None = None,
) -> None:
    if message is not None:
        await self._run(self._c.commit, message=message, asynchronous=False)
    elif offsets is not None:
        await self._run(self._c.commit, offsets=offsets, asynchronous=False)
    else:
        raise ValueError("commit requires either message or offsets")

Existing callers (validation-error DLQ paths in nlp_service/main.py and llm_service/main.py) keep using message= and don't change.

#3 — services/llm_service/handler.py: split into classify_only + persist_classifications

Replace the existing single handle() with two coroutines.

classify_only(msg, session_factory, llm_client) -> dict: Phase 2. Fence check (DB read) + OpenAI call + the existing cost/duration logging. No DB writes. Returns one of:
- {"kind": "stale"}
- {"kind": "classified", "result": {...}}
- {"kind": "error", "exc": Exception}

persist_classifications(items, session_factory) -> None: Phase 3. items is list[tuple[ClassificationRequest, dict]] (msg + classification result). One DB transaction containing:
- START_LLM_SQL via session.execute(stmt, [{"id": d, "rid": r} for d, r in unique_doc_runs]) — predicate already idempotent; deduping on the application side avoids wasted no-op writes.
- UPDATE_TOKEN_SQL via session.execute(stmt, [params_per_item, ...]) — same single-row SQL we have today; SQLAlchemy + asyncpg pipeline this efficiently.
- DONE_TRANSITION_SQL once per unique document_id. Capture RETURNING for the existing done-transition log line. Sequential is fine — typical batch has 1–3 unique docs.

If items is empty (whole batch was stale): early return, do nothing.

START_LLM_SQL moves from before the OpenAI call (current handler.py:42-46) into this transaction. Predicate WHERE llm_started_at IS NULL keeps the semantics correct.

Delete the old single-function handle().

#4 — services/llm_service/main.py: rewrite the consumer loop

Two helpers + a thin main loop:

async def _fill_batch(consumer, producer, settings) -> list[tuple[ClassificationRequest, Message]]:
    """Block on first message; then wait up to llm_batch_timeout_ms for more.
    Schema-invalid messages go to DLQ + commit inline (not in returned batch)."""
    ...

async def _process_batch(batch, consumer, session_factory, llm_client) -> None:
    if not batch:
        return

    outcomes = await asyncio.gather(
        *(classify_only(msg, session_factory, llm_client) for msg, _ in batch)
    )

    classified: list[tuple[ClassificationRequest, dict]] = []
    has_error = False
    for (msg, _kmsg), outcome in zip(batch, outcomes):
        if outcome["kind"] == "classified":
            classified.append((msg, outcome["result"]))
        elif outcome["kind"] == "error":
            has_error = True
        # stale: nothing to do; covered by watermark commit if no errors

    if classified:
        try:
            await persist_classifications(classified, session_factory)
        except Exception:
            log.exception("persist failed; will redeliver entire batch")
            return

    if has_error:
        return  # don't commit; redeliver

    # Watermark commit: highest offset+1 per (topic, partition).
    watermarks: dict[tuple[str, int], int] = {}
    for _, kmsg in batch:
        key = (kmsg.topic(), kmsg.partition())
        if kmsg.offset() > watermarks.get(key, -1):
            watermarks[key] = kmsg.offset()
    tps = [TopicPartition(t, p, off + 1) for (t, p), off in watermarks.items()]
    await consumer.commit(offsets=tps)


# Main loop:
while not stopping:
    batch = await _fill_batch(async_consumer, producer, settings)
    if batch:
        await _process_batch(batch, async_consumer, session_factory, llm_client)

No drain logic at shutdown — the main loop awaits _process_batch per iteration, so when stopping=True is observed at the top, nothing is in flight.

#5 — Comment block above _process_batch

Three bullets:
- Why batching: parallel IO on OpenAI, one DB transaction per batch keeps the documents row single-writer, one watermark commit per partition is the canonical Kafka consumer pattern.
- Failure semantics: any error in classify or persist → no commit → entire batch redelivers. Idempotency (stale-drop + WHERE llm_classification IS NULL + START_LLM_SQL predicate + DONE_TRANSITION_SQL predicate) makes duplicates safe no-ops.
- Tradeoff knobs: LLM_BATCH_SIZE controls fan-out; LLM_BATCH_TIMEOUT_MS is the latency floor under sparse traffic.

#6 — docs/03-tradeoffs.md §3.1: new Decision 8

Match the existing decision format (alternatives / choice / what we give up). Three short paragraphs.

- Alternatives considered: (a) serial consumer (current); (b) semaphore-bounded in-flight, commit-per-task; (c) batch parallel classify + bulk persist + watermark commit.
- Choice: (c). Canonical Kafka read–process–commit-per-batch. Single-writer DB per document preserved. One transaction + one commit per batch instead of N + N.
- What we give up: small latency floor from LLM_BATCH_TIMEOUT_MS under sparse traffic; head-of-line blocking inside a batch (one slow OpenAI call delays its batch's persist phase); on any error in the batch, the whole batch redelivers — bounded duplicate OpenAI cost capped at LLM_BATCH_SIZE per error event. Acceptable for the workload.

Tests

Existing tests

All 11 must still pass. test_concurrent.py, test_happy_path.py, test_stale_messages.py, test_llm_retry.py should continue to work — LlmClient.classify is still called per message inside classify_only, retry/breaker still wraps it. Verify.

New test — tests/integration/test_llm_concurrency.py

Prove parallelism, not just absence of regression.

- Use the slow-classify mock pattern from test_progress_visibility.py:21-34 (~50ms per call).
- Submit one document with ~25 named entities (inline text, similar to _PROGRESS_TEXT — don't depend on demo_documents/).
- Time wall-clock from POST to DONE.
- Assert wall_time < 0.4 * (n_entities * 0.05). With LLM_BATCH_SIZE=20 defaulted, 25 entities = 2 batches of ~50ms each plus overhead — well under 0.4s. Generous threshold to avoid CI flakes.
- Comment the threshold reasoning so a future reader knows what to relax if it flakes.

Done criteria

- make test passes (12 tests, was 11).
- make demo finishes in well under a minute (was ~5 min). Verify by running it once against a fresh docker compose up --build.
- LLM_BATCH_SIZE and LLM_BATCH_TIMEOUT_MS in .env.example and LlmSettings, defaulted to 20 / 200.
- New Decision 8 in docs/03-tradeoffs.md §3.1.
- One commit covering everything; commit message references the §3.1 decision and the wall-clock improvement seen on make demo.
- No changes outside the files listed above.
