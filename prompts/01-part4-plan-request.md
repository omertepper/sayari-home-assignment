---
sent_by: user
phase: part-4 / planning
---

We're implementing Part 4 (Working POC) of the Sayari Backend Team Lead home assignment. Before you do any implementation, I want a detailed, reviewable plan.

## Context already in this repo

- `assignment.pdf` — the full assignment. Part 4 "Working POC" is the scope (§4.1–4.8 + the Deliverables table).
- `01-analysis.md` — Part 1, completed (architectural problems of the legacy system).
- `02-design.md` — Part 2, completed (architecture, tech choices, data model, service contracts, stale-message mechanism, outbox, duration tracking, migration, observability, resilience).
- `03-tradeoffs.md` — Part 3, completed (design tradeoffs, failure scenarios, alerting & runbooks).

**Read all four of these before planning.** The plan must respect the design choices already made: Kafka (KRaft single broker), PostgreSQL, docker-compose + testcontainers, run-fencing via `documents.current_run_id`, transactional outbox, idempotent `DONE` transition, per-token messages, partition-by-`document_id`, OpenAI `gpt-4o-mini` for classification, spaCy `en_core_web_sm` for extraction. Prometheus + Grafana for observability are currently out of scope. If anything in the design docs is unclear or underspecified, **flag it in the plan — don't invent**.

## What I want you to produce now

A written implementation plan, nothing else. No code, no file creation. The plan should let me approve or push back before any work starts. Return it as a single markdown document in the chat.

The plan must cover:

1. **Repo layout.** Full directory tree of the POC showing service boundaries and shared libraries.

2. **Phase / dependency graph.** Which subagents run in parallel vs. sequentially, and why. Infrastructure + shared lib are usually the bottleneck; service implementations fan out after.

3. **Subagent decomposition.** Default to parallel subagents; only serialize when there's a real dependency. For each subagent specify:
   - Clear responsibility and the exact files it will produce.
   - Inputs it depends on (which phase it runs in).
   - Acceptance criteria (how I'll know it's done).
   - Draft prompt you'll send to that subagent.
   - An explicit instruction that the subagent **loads `/karpathy-guidelines` at the start and keeps those principles in mind throughout, and runs `/simplify` on its own output before handing off**. Both are non-optional.

4. **Coverage of Part 4 deliverables.** Every item in §4.1–4.8 and the Deliverables table must map to a specific subagent. In particular:
   - Services: `nlp-service`, `llm-service`, `orchestrator`, `api` (§4.1).
   - Real NLP via spaCy (§4.2); real LLM via OpenAI `gpt-4o-mini` with structured outputs / JSON mode (§4.3).
   - Core features (§4.4): decoupled comms via Kafka + outbox, per-token storage, stale-message detection, progress tracking (`processed_count / total_tokens`), duration tracking (4 timestamps per design §2.5).
   - Three test documents (§4.5): small (5–10 entities), medium (20–50), large (100+).
   - Demo script (§4.6) exercising happy path, progress visibility, stale-message kill-and-restart, concurrent documents, token query API, and an NLP-vs-LLM disagreement case.
   - Local setup (§4.7): `./start.sh` / `docker-compose up`, `OPENAI_API_KEY` from env.
   - Code quality expectations (§4.8): clean structure, error handling (OpenAI rate limits/timeouts, Kafka broker unavailability, DB outages — use the resilience stack from design §2.8), env-based config, README with setup + architecture, integration tests via testcontainers, cost-aware LLM usage (classification cache on `(text, nlp_label, prompt_version)`, prompt caching, batching where it makes sense, bounded retries).
   - **Agentic proficiency (Deliverables table):** a `prompts/` directory in the repo that commits every prompt I send you, including this one, as a running log.

5. **Cross-cutting concerns.** How each subagent handles: configuration (pydantic-settings), structured logging with per-document correlation IDs, observability instrumentation (`/metrics` endpoints serving the metrics from design §2.7), and the retry/circuit-breaker behavior from design §2.8.

6. **Risk register.** Anything you see as underspecified or likely to go wrong during implementation (spaCy model download in Docker, Kafka consumer testing with testcontainers, OpenAI structured outputs quirks, port conflicts in docker-compose, cold-start timing for the demo script, etc.). For each risk: proposed mitigation and owning subagent.

7. **Order and timing.** A realistic sequencing that maximizes parallelism but respects dependencies. Name anything that could bottleneck the whole plan and whether it can be parallelized further.

## Guardrails for the plan itself

- **Don't over-engineer.** This is a POC, not production. Pick the simplest thing that demonstrates each required feature. If the design docs suggest a production feature (e.g., OTel tracing, Aurora Multi-AZ) that isn't required for the POC, leave it out and note it as future work.
- **Don't invent design decisions.** Follow what the md files specify. If they don't specify something, ask in the plan instead of guessing.
- **Every file listed in the plan must have a purpose.** No speculative "might need" files.
- **Every subagent must use `/karpathy-guidelines` throughout and `/simplify` before handing off.** If a subagent's scope is too small to benefit from either, either merge it into another or drop it.

After I approve the plan, I'll tell you to execute it.
