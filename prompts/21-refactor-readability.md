---
sent_by: user
phase: part-4 / refactor (readability)
---

Refactor: split nlp handler + de-duplicate llm parse + share retry policy

(Three pure-refactor wins:
 1. Split `services/nlp_service/handler.py:handle()` into top-level + four helpers (_is_current_run, _persist_extraction, _token_rows, _classification_messages).
 2. De-duplicate the parse-or-DLQ block in `services/llm_service/main.py:_fill_batch()` via a new `_parse_or_dlq` helper.
 3. Share the retry-with-DLQ logic between both consumer mains via `process_with_retry` in `libs/shared/resilience.py`.

Behavior unchanged; SQL/contracts/log message text for "stale message dropped" preserved; one commit covering all three.)
