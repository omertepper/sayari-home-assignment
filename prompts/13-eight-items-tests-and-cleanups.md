---
sent_by: user
phase: part-4 / cleanup + tests
---

Eight items: #1–4 are new tests, #5–8 are small code changes. They're independent. Suggested order: do #5–8 first (small, isolated, won't break anything), then add the tests against the new code state.

Conventions to follow:
- Use the existing services fixture and monkeypatch-based mock pattern in tests/integration/conftest.py
- Match the handler / queries / main split per service
- No new dependencies
- Run make test at the end; all tests must pass
- No drive-by fixes — only these eight items

---
Code changes

#5 — Skip START_LLM_SQL write after first

services/llm_service/queries.py:5-13. Current statement uses COALESCE so it's logically idempotent but writes on every classification. Replace the COALESCE with a WHERE llm_started_at IS NULL predicate so subsequent messages match zero rows:

UPDATE documents
   SET llm_started_at = NOW(),
       updated_at = NOW()
 WHERE document_id = :id
   AND current_run_id = :rid
   AND llm_started_at IS NULL

#6 — Document the dual outbox-relay setup

services/api/main.py:25 and services/nlp_service/main.py:33 both spawn relay_loop. FOR UPDATE SKIP LOCKED in libs/shared/outbox.py:47 makes this safe. Keep both — they give redundancy across services. Add a one-line comment at each spawn site: # shared outbox table; FOR UPDATE SKIP LOCKED makes concurrent relays safe.

If you think centralizing into one service is clearly better, push back with reasoning before changing.

#7 + #8 — Fold SELECT_TOTAL_TOKENS_SQL into DONE_TRANSITION_SQL via RETURNING

services/llm_service/queries.py:33-55 and services/llm_service/handler.py:87-95. Single change:

1. Add RETURNING total_tokens, llm_ended_at to DONE_TRANSITION_SQL.
2. In handler.py, replace the if done_result.rowcount == 1: ... scalar(SELECT_TOTAL_TOKENS_SQL...) block with reading the returned row from the UPDATE directly. Log both total_tokens and llm_ended_at in the done transition log line.
3. Delete SELECT_TOTAL_TOKENS_SQL and its import from handler.py.

This eliminates one round-trip and the separate SELECT.

---
Tests

#1 — NLP-vs-LLM disagreement scenario (§4.6)

New file: tests/integration/test_nlp_llm_disagreement.py.

The autouse mock_llm_classify fixture (conftest.py:111-126) maps spaCy labels to a fixed table — disagreements would only be naming differences (ORG→COMPANY), not real semantic disagreements. Override the mock for this test to produce a meaningful contradiction.

Suggested approach: install a per-test mock that returns "COMPANY" whenever nlp_label == "PERSON" (or another deliberate inversion). Submit a document with at least one PERSON entity, poll to DONE, then GET /documents/{id}/tokens. Assert that at least one token has nlp_label="PERSON" and llm_classification="COMPANY" — i.e., the LLM contradicted the NLP, and the disagreement is preserved in storage and visible via the API.

The autouse fixture installs first; you'll need to re-monkeypatch inside the test (or via a fixture override) to replace classify with the disagreement-producing version.

#2 — Progress-visibility snapshot (§4.6)

New file: tests/integration/test_progress_visibility.py.

Submit a document, poll /documents/{id}/status rapidly during processing, capture frames, and assert at least one frame shows 0 < classified_count < total_tokens.

The default mock is too fast to observe intermediate state reliably. Install a slow-classify override for this test (await asyncio.sleep(0.05) inside the fake) and use a document with ~30+ entities (embed the text inline; don't depend on demo_documents/). Poll at ~20ms intervals.

Assertion: across all polled frames, at least one frame satisfies total_tokens > 0 and 0 < classified_count < total_tokens. Don't assert exact counts — that's timing-dependent and flaky.

#3 — Circuit breaker unit test

New file: tests/integration/test_circuit_breaker.py (testpaths in pyproject.toml only includes tests/, so the file location is fine). Test libs/shared/resilience.py:CircuitBreaker directly — no integration stack needed.

Cases:
- N consecutive failures transition state from CLOSED to OPEN; subsequent call() raises CircuitBreakerOpen without invoking the wrapped function (assert via a counter on the wrapped function).
- After reset_timeout_seconds elapses, the next call probes (HALF_OPEN); if it succeeds, breaker closes; if it fails, breaker re-opens.
- A successful call in CLOSED resets the failure counter (i.e., failure_threshold-1 failures followed by a success then failure_threshold-1 failures should not open).

Use small thresholds for fast tests: failure_threshold=2, reset_timeout_seconds=0.1.

#4 — LLM retry on transient error (rate limit)

New file: tests/integration/test_llm_retry.py.

Goal: verify retry_openai in libs/shared/resilience.py:31-39 works end-to-end. The retry wraps the inner _call in services/llm_service/openai_client.py:52-54, so you must mock at a lower level than the existing LlmClient.classify mock — otherwise you bypass the retry entirely.

Mock AsyncOpenAI.chat.completions.create (not LlmClient.classify) so it raises openai.RateLimitError on the first call and returns a valid response on the second. Submit a document with one entity, poll to DONE, assert successful completion. This actually exercises the retry path.

Note: constructing a valid AsyncOpenAI response stub takes some boilerplate — the response needs choices[0].message.content (a JSON string matching CLASSIFICATION_SCHEMA) and usage.prompt_tokens / usage.completion_tokens. Look at the real response shape in openai_client.py:42-48.

---
Done criteria

- All existing tests still pass; four new tests pass; make test is green.
- Sanity check each new test by temporarily breaking the corresponding production code (revert one change at a time) and confirming the test fails as expected.
- One commit per logical group: one for code changes #5–8 together, one per new test file (or one for #1+#2 and one for #3+#4 if that groups more naturally).
- No changes outside the eight items above.
