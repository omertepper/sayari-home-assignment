# Sayari Document-Processing POC

A proof-of-concept of the architecture designed in [`docs/02-design.md`](docs/02-design.md): a FastAPI orchestrator writes a transactional outbox, which feeds Kafka, which feeds a spaCy NLP service, which fans out per-token messages back through Kafka to an OpenAI LLM service, with PostgreSQL as the source of truth. The runtime uses real spaCy (`en_core_web_sm`) and real OpenAI (`gpt-4o-mini`); no mocks in the running stack.

## Prerequisites

- Docker and Docker Compose
- An `OPENAI_API_KEY` (paid or free trial — `gpt-4o-mini` is cheap; the demo runs cost cents)
- For tests: Python 3.12 and ~600 MB free disk for testcontainer images
- For the demo script: `jq`, `curl`, and standard POSIX tools

## Quickstart

```bash
cp .env.example .env
# Edit .env — set OPENAI_API_KEY=sk-...

./start.sh    # equivalent: docker compose up --build

# In another shell:
curl -XPOST http://localhost:8080/process \
     -H 'Content-Type: application/json' \
     -d '{"document_id":"doc-123","text":"John Smith works at Acme Corp in New York."}'

# Poll status (also visible in api logs)
curl http://localhost:8080/documents/doc-123/status

# Filter tokens by LLM classification
curl 'http://localhost:8080/documents/doc-123/tokens?classification=PERSON'
```

Status returns `DONE` once every extracted token has a classification. For the example above, expect three tokens (`John Smith`, `Acme Corp`, `New York`) and end-to-end completion in a few seconds.

## Architecture

`POST /process` writes a row to `documents` (bumping `current_run_id`) and an `outbox_events` row in a single DB transaction. A relay publishes the outbox row to Kafka's `extraction-requests` topic. The NLP service consumes it, runs spaCy, inserts tokens, and fans out one `classification-requests` message per token (also via the outbox). The LLM service consumes those, calls OpenAI, updates each token's classification, and transitions `status` to `DONE` once `classified_count == total_tokens`. Every consumer fences on `documents.current_run_id` so messages from a superseded run drop silently.

The mermaid diagram, message schemas, and component responsibilities live in [`docs/02-design.md` §2.3](docs/02-design.md#23-service-communication).

Design docs:

- [`docs/01-analysis.md`](docs/01-analysis.md) — what was wrong with the legacy blob-centric system
- [`docs/02-design.md`](docs/02-design.md) — the new architecture
- [`docs/03-tradeoffs.md`](docs/03-tradeoffs.md) — design decisions, failure scenarios, observability and on-call

## Demo

`./demo/demo.sh` walks six scenarios end-to-end against a running stack (`docker compose up` must already be up):

- **Happy path** — full pipeline on a small document, ending in `status = DONE`.
- **Progress visibility** — `classified_count / total_tokens` updates live during classification.
- **Stale-message kill-and-restart** — kills `nlp-service` mid-run, re-`POST`s the same `document_id` to bump `current_run_id`, and shows the in-flight messages from the dead run get dropped by the run fence.
- **Concurrent documents** — three documents in flight on the same stack don't interfere.
- **Token query API** — pagination (`limit`, `offset`) and filtering (`classification`, `nlp_label`).
- **NLP vs LLM disagreement** — surfaces a row where spaCy's `nlp_label` and the LLM's `llm_classification` disagree, illustrating the value of the second-opinion stage.

## Tests

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev]'
python -m spacy download en_core_web_sm
pytest tests/integration -x
```

The integration suite uses `testcontainers` to bring up ephemeral Kafka and Postgres per session and mocks the OpenAI client — no real API calls, no `OPENAI_API_KEY` needed for tests. First run pulls images (~1–3 min); subsequent runs are under a minute.

## Configuration

All configuration is environment variables, loaded from `.env` (or `.env.example` as the template):

| Variable | Purpose |
| --- | --- |
| `OPENAI_API_KEY` | Required for the LLM service. Tests don't need it. |
| `DATABASE_URL` | Postgres URL with the `asyncpg` driver. Defaults to the compose-internal hostname. |
| `KAFKA_BOOTSTRAP` | Kafka broker `host:port`. |
| `LOG_LEVEL` | structlog level (`INFO` by default). |
| `API_GROUP_INSTANCE_ID`, `NLP_GROUP_INSTANCE_ID`, `LLM_GROUP_INSTANCE_ID` | Kafka static-membership IDs. Keep stable across restarts — see `docs/02-design.md` §2.4. |
| `API_PORT`, `POSTGRES_PORT`, `KAFKA_PORT` | Host port overrides. Set if the defaults (8080 / 5432 / 9092) collide on your machine. |

## Project layout

```
docs/                  Design docs (analysis, design, tradeoffs)
db/                    init.sql — schema applied at Postgres bootstrap
libs/shared/           Pydantic message models, SQLAlchemy ORM, async confluent-kafka
                       wrappers, transactional outbox helpers, structlog setup,
                       tenacity retry policies and a circuit breaker
services/api/          FastAPI app: POST /process, GET /status, GET /tokens,
                       GET /healthz; runs the inline outbox relay
services/nlp_service/  Kafka consumer; loads spaCy en_core_web_sm at import;
                       run-fences on documents.current_run_id; idempotent
                       token inserts via UNIQUE(document_id, run_id, start_char, end_char)
services/llm_service/  Kafka consumer; OpenAI gpt-4o-mini with JSON-schema
                       structured outputs; tenacity retry plus circuit breaker;
                       idempotent classification UPDATE; performs the
                       'CLASSIFYING' → 'DONE' transition described in §2.5
demo/                  Test documents and demo.sh covering the six scenarios above
tests/integration/     testcontainers-based pytest suite (Phase 2a)
prompts/               Every prompt the agent received during this build —
                       agentic-proficiency deliverable
docker-compose.yml     One Postgres, one Kafka (KRaft single broker),
                       and the three services
start.sh               Thin wrapper around docker compose up --build
```

## What's NOT in this POC

So an evaluator doesn't go looking for it:

- **No Prometheus, Grafana, or `/metrics` endpoints.** Observability is structured JSON logs only. Cost-per-call is logged on every classification (`usd=...`); aggregation is a job for a log pipeline, not part of the POC. The Prometheus + Grafana stack in `docs/02-design.md` §2.7 is part of the design, deliberately deferred from the implementation.
- **No alembic migrations.** The schema in `db/init.sql` is applied once by the Postgres entrypoint at first boot.
- **No auth.** Out of scope per `docs/02-design.md` §2.3.
- **No classification cache table.** Called out in `docs/03-tradeoffs.md` §3.1 Decision 2 as the obvious next iteration; the system prompt is short enough that OpenAI's prompt caching does not trigger.
- **No DLQ consumer.** Schema-invalid messages land on `*-dlq` and accumulate; nothing reads them.
- **No distributed tracing.** Flagged as future work in `docs/03-tradeoffs.md` §3.3.

## Prompts log

The `prompts/` directory contains every prompt sent to the agent during this build, in chronological order — the **agentic proficiency** deliverable.
