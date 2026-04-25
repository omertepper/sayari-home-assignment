---
sent_by: user
phase: part-4 / refactor (readability — Win #4)
---

Refactor: extract a shared consumer_runtime context manager

(Pull the engine / session factory / producer / consumer / signal handlers /
optional outbox relay setup into one async context manager in
`libs/shared/runtime.py` so each consumer's `main()` shrinks to its actual
unique behavior — the consumer loop. Both consumer mains shrink from ~80
lines to ~25–30. Use asyncio.Event for the stop flag instead of a nonlocal
boolean. Keep api service untouched — its FastAPI lifespan is a different
shape.

One commit. All 12 existing tests must pass. Don't auto-run make demo-stale.)
