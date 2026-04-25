---
sent_by: user
phase: part-4 / hardening
---

I want you to address the following issues:

## Issue 1 — NLP fence check is in a separate transaction from the writes

**File:** `services/nlp_service/handler.py`

**Problem:** The fence check (`get_current_run_id` in the first `session.begin()` block) and the writes (token inserts, outbox enqueues, FINALIZE) happen in two separate transactions. Between them a fresh `POST /process` can bump `current_run_id`, leading to orphan token rows tagged with the stale `run_id` and wasted classification publishes that get fence-dropped downstream.

**Fix:** Collapse both into a single transaction that takes a row-level lock on the documents row up front. Concretely:

1. Open one `session.begin()` for the whole handler body.
2. Replace `get_current_run_id(session, msg.document_id)` with a `SELECT current_run_id FROM documents WHERE document_id = :id FOR UPDATE` — this serializes against any concurrent `POST /process` UPSERT for the same document (the API's UPSERT will block until this transaction commits or rolls back).
3. Keep the early-return for stale-drop (commit the empty transaction; the offset commit path in `main.py` is unchanged).
4. The token inserts, outbox enqueues, and FINALIZE_DOCUMENT_SQL stay where they are — but now they're in the same transaction as the fence read.
5. Run spaCy *outside* the transaction (it's CPU-bound and shouldn't hold a row lock). Order: open transaction → fence read with FOR UPDATE → if stale, return → close transaction → run spaCy via `asyncio.to_thread` → open a *second* transaction → re-check the fence with FOR UPDATE → inserts + enqueues + FINALIZE → commit. Yes, that's two transactions, but the second one re-validates the fence under lock and the lock window is short.

Alternative if the above feels too heavy: keep the single existing fence read but add `AND current_run_id = :run_id` to the token INSERT_TOKEN_SQL `WHERE` clause via a `WHERE EXISTS (SELECT 1 FROM documents WHERE document_id = :document_id AND current_run_id = :run_id)` predicate. This is simpler but writes one extra subquery per insert — discuss in your commit message which you picked and why.

**Acceptance:** Add an integration test in `tests/integration/test_concurrent_runs.py` that:
- Submits Run #1 for a document.
- Waits for `total_tokens` to be NULL still but tokens to be present (mid-extraction). If that's hard to time deterministically, instead: submit Run #1, immediately submit Run #2 (which bumps `current_run_id`), and assert that no token row exists with `run_id = run_1` AND `llm_classification IS NOT NULL` after the dust settles, OR — preferred — assert that `(SELECT COUNT(*) FROM tokens WHERE run_id = run_1) == 0` once Run #2 reaches `DONE`. The second formulation is the cleaner property and matches the fix's intent.

---

## Issue 2 — Outbox relay holds row locks across the Kafka publish

**File:** `libs/shared/outbox.py`

**Problem:** `relay_loop` does `SELECT ... FOR UPDATE SKIP LOCKED`, then `await producer.produce(...)` while still holding the row lock, then `UPDATE published_at`, then commits. Broker latency spikes extend the lock window and contend with API outbox writes.

**Fix:** Split into two transactions per row.

1. Transaction A: `SELECT ... FOR UPDATE SKIP LOCKED LIMIT :batch_size`, mark each row with a `claimed_at = NOW()` timestamp (you'll need to add a `claimed_at TIMESTAMPTZ` column to `outbox_events` in `db/init.sql`), commit. Now the rows are claimed but the locks are released.
2. For each claimed row: `await producer.produce(...)` outside any transaction.
3. Transaction B (per row, or batched): `UPDATE outbox_events SET published_at = NOW() WHERE event_id = :event_id`, commit.

Crash semantics: if the relay dies between produce and `published_at` UPDATE, the row stays unpublished but `claimed_at IS NOT NULL` — add a stale-claim recovery mechanism: the SELECT in step 1 should pick up rows where `published_at IS NULL AND (claimed_at IS NULL OR claimed_at < NOW() - INTERVAL '60 seconds')`. This re-claims abandoned rows after a timeout. Document this in a comment.

Update the `idx_outbox_unpublished` partial index to match the new SELECT predicate. Update the schema migration in `db/init.sql` (no alembic in this POC — direct schema edit is fine, but call out in the commit that this is a breaking schema change for any existing deploys).

**Acceptance:** Existing outbox-driven tests (everything in `tests/integration/`) must still pass. Add one test that simulates a crash between produce and `published_at` UPDATE — you can do this by monkeypatching the UPDATE to raise once, then succeed. Assert the message ultimately reaches Kafka exactly-once-by-effect (i.e., the document still reaches `DONE`). At-least-once at the Kafka layer is acceptable; idempotency downstream handles it.

---

## Issue 3 — Unbounded retry on consumer handler exceptions = poison-message lockup

**Files:** `services/nlp_service/main.py`, `services/llm_service/main.py`

**Problem:** Schema-invalid messages get DLQ'd via the `ValidationError` branch, but a valid-but-poisonous message that causes `handle()` (or `_process_batch`) to raise for non-transient reasons → no commit → Kafka redelivers → infinite loop with a 1-second sleep. No retry counter exists.

**Fix:** Add a per-offset retry counter and DLQ on threshold.

1. In each consumer's main loop, maintain an in-memory `dict[(topic, partition, offset), int]` of attempt counts.
2. On handler success (or stale-drop), drop the entry.
3. On handler failure, increment. If the count reaches `MAX_HANDLER_ATTEMPTS` (default 5, configurable via env), produce the original message bytes to the appropriate `*-dlq` topic, log at error level with the full exception, commit the offset on the main topic, and drop the entry.
4. For the LLM service, the unit of work is a batch — track retry count per (topic, partition, max_offset_in_batch). Easier alternative: track per individual offset in the batch; if any one crosses the threshold, DLQ that one message (you'll need to refactor `_process_batch` to support partial-batch commit, or just DLQ the whole batch and commit the watermark — simpler, and acceptable since persistent failures should be rare).

Add `MAX_HANDLER_ATTEMPTS: int = 5` to `BaseAppSettings` in `libs/shared/config.py`.

**Acceptance:** Add a test that monkeypatches the handler to always raise, submits a document, and asserts that within `MAX_HANDLER_ATTEMPTS * (poll_interval + sleep)` the message lands in the DLQ topic and the consumer continues to make progress on subsequent messages. Verify by checking the DLQ topic with a fresh consumer.

---

## Issue 4 — `list_tokens` API does not filter by `run_id`

**File:** `services/api/routes.py` (the `list_tokens` handler) and `services/api/queries.py` (the helpers)

**Problem:** The endpoint returns tokens across all historical runs of the document. Pagination is incoherent under multiple runs.

**Fix:** By default, scope to the current run.

1. In `list_tokens_count_sql` and `list_tokens_select_sql`, the WHERE clause must include `run_id = (SELECT current_run_id FROM documents WHERE document_id = :id)`. Adjust the f-string composition in `routes.py` accordingly — the cleanest way is to make the run-id scoping unconditional (always added) rather than another optional filter.
2. Optionally add a `?include_all_runs=true` query param to opt in to the old behavior. Default off.
3. Update the test `test_token_filter_and_pagination` to additionally cover: submit doc, wait for DONE, submit again (Run #2), wait for DONE, then assert `GET /tokens` returns Run #2's tokens only and the count matches Run #2's `total_tokens`.

**Acceptance:** New test passes. Existing `test_token_filter_and_pagination` still passes (single-run case is unaffected).

---

## Issue 5 — Token inserts in NLP run sequentially, one round-trip each

**File:** `services/nlp_service/handler.py`

**Problem:** The `for ent in entities: await session.execute(INSERT_TOKEN_SQL, {...})` loop does N sequential round-trips. Same shape for the outbox enqueues immediately after.

**Fix:**

1. Replace the per-entity insert loop with one `executemany`: `await session.execute(INSERT_TOKEN_SQL, [{...} for ent in entities])`. SQLAlchemy translates this into a multi-row insert. The `ON CONFLICT DO NOTHING` already handles partial-overlap redelivery.
2. Replace the per-token outbox enqueue loop similarly. The current `enqueue` helper inserts one row at a time; either (a) add a `enqueue_many` helper to `libs/shared/outbox.py` that does an `executemany` over `outbox_events`, or (b) inline a single multi-row INSERT in the handler. (a) is cleaner — do that.
3. The `SELECT_TOKENS_SQL` re-read still happens once after the insert; that's fine.

**Acceptance:** Existing tests pass. Add a micro-benchmark assertion to `tests/integration/test_happy_path.py`: process the existing happy-path text and assert NLP duration (from `status["durations"]["nlp_seconds"]`) is below some loose threshold (e.g., 2 seconds — the change should be ~10x faster on the insert phase, so this is comfortable headroom). Don't make it tight — flaky timing tests are worse than no test.

---

## Issue 6 — Concurrent classifies in `asyncio.gather` share structlog contextvars

**File:** `services/llm_service/handler.py` (`classify_only`) and `services/llm_service/main.py` (`_process_batch`)

**Problem:** `bind_contextvars(document_id=..., run_id=...)` inside `classify_only` mutates the *outer* task's context (because `asyncio.gather` does not isolate contexts). All 20 parallel classifies see whichever ran most recently. Log correlation breaks under load.

**Fix:** Stop using contextvars inside the parallel section. Two options — pick (b):

(a) Wrap each gathered call with `asyncio.create_task(coro, context=copy_context())`. Works, but it's easy to regress next time someone touches this code.

(b) Drop the `bind_contextvars` call from `classify_only`. Pass `document_id` and `run_id` as explicit kwargs to every log call inside `classify_only`. The function is small and there are only two log lines (`"stale message dropped"` and `"classification call"`) — adding the kwargs is a one-line change per call.

Audit the rest of the codebase for the same pattern: `bind_contextvars` inside any function called from `asyncio.gather` is a bug. The only other place I'd check is the NLP handler — the binds at the top of `handle()` are fine because the handler runs serially per consumer, but verify nothing inside `extract` or the loops gets gathered.

**Acceptance:** No new test required for this — the bug is observability-only and not behavioral. But: confirm `make test` still passes (especially `test_llm_concurrency.py` — that's the parallel-batch test). Add a one-line comment above `_process_batch`'s `asyncio.gather(...)` line noting why contextvars mustn't be used inside the gathered coroutines.

---

## Final steps

1. Run `make test` after every issue, not just at the end. If any test breaks, stop and fix before moving on.
2. After all six issues are fixed and tests pass, commit each issue as its own commit with a descriptive message (e.g., `nlp: collapse fence check and writes into single transaction`). Six commits total. Do not squash.
3. Update the "What's NOT in this POC" section in `README.md` if any of these were called out there (Issue 3 in particular, since the trade-offs doc mentioned DLQ for poison messages but the implementation lacked it — now it has it).
4. Don't touch `docs/01-analysis.md`, `docs/02-design.md`, `docs/03-tradeoffs.md`. The design is unchanged; only the implementation tightens up.
