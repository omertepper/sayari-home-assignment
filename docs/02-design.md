# Part 2: Architecture Design

## 2.1 Technology Selection

### Messaging / Queuing

The spec lists message queues, event streams, and HTTP callbacks. The first choice is bigger than the broker selection: **sync HTTP (or HTTP callbacks) vs async messaging.**

| Dimension | HTTP callbacks (sync / webhook) | Async messaging (queue / stream) |
|---|---|---|
| Durability on consumer crash | Lost unless the producer retries with explicit state | Broker retains; redelivery is automatic |
| Backpressure | Producer must wait, throttle, or drop | Consumer pulls at its own rate |
| Fan-out (1 → N, e.g. extraction → N classifications) | Producer iterates; N calls, N failure modes to manage | Publish once; consumers pull independently |
| Replay / backfill after a bad deploy | Not available | Built-in (offset rewind / stream replay) |
| Producer ↔ consumer coupling | Producer must know consumer URLs and contracts | Producer writes to a topic; consumers come and go |
| Observability primitives | Request logs, custom tracking | Queue depth, consumer lag, throughput as first-class metrics |

**Why async messaging wins here:** almost every architectural problem identified in Part 1 traces back to the legacy sync-HTTP flow (orchestrator synchronously calls NLP, synchronously calls LLM, polls for completion). That pattern is exactly what we're replacing. Messaging gives us per-token work decomposition without the orchestrator managing N in-flight calls, crash recovery that doesn't require rebuilding in-flight state from scratch, natural backpressure bounded by OpenAI latency rather than the producer throttling itself, and replay for reprocessing after a bad prompt version.

HTTP callbacks still have a role - e.g., client-facing "document processed" webhooks - but that's out of scope for this pipeline and not on the critical path.

With the sync-vs-async choice made, the remaining question is which messaging technology. Four credible candidates:

| Dimension | Apache Kafka (chosen) | Redis Streams | AWS SQS + LocalStack | RabbitMQ |
|---|---|---|---|---|
| Partition-by-key ordering | Native (key → partition) | Single stream only | FIFO queues (throughput-limited) | Per-queue, needs consistent hash exchange |
| Consumer group scaling | Native, cooperative-sticky rebalancing | `XREADGROUP` with consumer groups | Visibility timeout model | Competing consumers |
| Replay / offset rewind | Native (retention-based) | Trimmed streams only | Not available | Not available |
| Multiple independent consumer groups per topic | Native | Possible but awkward | One queue per consumer pattern | Via exchanges/bindings |
| At-least-once + idempotency story | Offsets + consumer-side dedup | `XACK` + PEL | Visibility timeout + dedup | Acks + manual dedup |
| Local dev footprint | 1 container (KRaft mode), ~10–15s boot | 1 container, ~2s boot | 1 LocalStack container, ~15–30s boot, occasional flakiness | 1 container, ~5s boot |
| Production migration path | MSK / Confluent Cloud / self-managed | ElastiCache / self-managed Redis | Native AWS | Amazon MQ / self-managed |
| Operational complexity | Higher (topics, partitions, consumer groups) | Low | Low (managed) | Medium |

**Choice: Apache Kafka (KRaft mode, single broker locally).**

Three reasons:

1. **Partition-by-`document_id` gives per-document ordering for free.** All classification messages for one document land on the same partition and same consumer, so classification updates never race and the fence check sees a consistent view of `current_run_id`.
2. **Replay matches real operational needs.** A bad prompt version or downstream bug is the difference between "reprocess the last 24 hours in 10 minutes" and "rebuild the state by hand." Redis Streams' trimming and SQS's delete-on-ack both foreclose this.
3. **Consumer groups match how this pipeline will scale.** The LLM stage is the obvious horizontal-scaling pressure point; Kafka consumer groups with cooperative-sticky rebalancing are the industry-standard answer.

**Alternatives rejected:** Redis Streams is lighter but has no replay and awkward per-key partitioning. SQS + LocalStack has a cleaner production story on AWS, but LocalStack's SQS emulation has timing quirks that affect demo reliability, and MSK/Confluent Cloud close the managed-offering gap. RabbitMQ adds no capability Kafka doesn't have, with a materially worse replay story.

---

### Data Storage

The spec lists SQL, NoSQL, document stores, key-value, and blob + index. Ruling out the categories that don't fit this workload before the main comparison:

- **Key-value (Redis, DynamoDB used as KV):** great for `get-by-token-id`, but the filter API (`?classification=PERSON&limit=50&offset=0`) needs secondary indexes across arbitrary fields. Pure KV forces us to either scan everything or maintain parallel indexes by hand in application code - wrong primitive for a query layer.
- **Wide-column (Cassandra, DynamoDB in wide-column mode):** designed for very high write throughput and geo-replication at scale. Our workload is neither, and the lack of multi-row ACID transactions makes the run transition (`current_run_id` bump + dependent field resets) awkward. Optimizing for a scale profile that doesn't exist.
- **Blob + external index (S3 + Elasticsearch / OpenSearch):** effectively what the legacy system was, with an index bolted on. Makes filtering work, but introduces two stores to keep in sync, no cross-store transactions, and a second operational surface for the same data. A single relational database subsumes both roles cleanly.

The credible finalists are **SQL** (represented by PostgreSQL) and a **document store** (represented by MongoDB). The detailed comparison:

| Dimension | PostgreSQL (chosen) | MongoDB |
|---|---|---|
| Fit for `documents` + `tokens` (1:N) | Foreign key + JOIN is purpose-built for this shape | Two viable shapes, neither great: embed (hits the 16 MB BSON limit on large docs), or reference across collections (loses the document-model advantage, and manual referential integrity) |
| Query flexibility (filter by classification, page, offset) | Native SQL - arbitrary WHERE combinations, window functions, CTEs for ad-hoc ops | Indexes on arbitrary fields + aggregation pipeline; fine for known queries, more effort for ad-hoc |
| Idempotency primitive | `UNIQUE` constraint + `ON CONFLICT DO NOTHING/UPDATE` | Upsert on unique index |
| Multi-row transaction (run transition) | Full ACID, native | Multi-doc transactions (4.0+) - work, but require a replica set, have a 60s default timeout, and cost throughput during the transaction |
| Schema enforcement | Strong, at the DB layer | Opt-in `$jsonSchema` validation - weaker by default, drift-prone |
| Local dev weight | 1 container | 1 container |
| Production path | RDS / Aurora | Atlas / DocumentDB |

**Choice: PostgreSQL.**

Three reasons dominate:

1. **1:N fit.** The `documents` → `tokens` relationship is textbook relational. MongoDB offers two modelling choices and neither is attractive here: embedding tokens inside the manifest document hits the 16 MB BSON ceiling for large documents - which is exactly the size ceiling that broke the legacy blob-centric design we're replacing. Referencing tokens across collections loses Mongo's document-model advantage and forces us to maintain referential integrity ourselves. Postgres's foreign key + ON DELETE CASCADE + JOIN is purpose-built for this shape.

2. **Transactional run transitions happen on every `POST /process`.** Atomically bumping `current_run_id`, clearing `total_tokens`, and resetting timestamps is one `BEGIN/COMMIT` in Postgres with obvious semantics. MongoDB supports multi-document transactions since 4.0, but they require a replica set even locally, have a 60-second default timeout, and carry a throughput penalty during the transaction window. For an operation on the hot path, the Postgres path is the less fragile one.

3. **SQL composability for operations and debugging.** The production filter API (`?classification=PERSON&limit=50&offset=0`) is simple enough in either store. But the on-call and analytics queries that will show up over time - ad-hoc joins, window functions, CTEs for run-over-run comparisons - are materially cleaner in SQL. Mongo's aggregation pipeline works but is a second language to learn and reason about.

Plus: schema enforcement. Postgres catches drift at the DB layer, which matters as the pipeline evolves (prompt versions, new fields on `tokens`). Mongo's `$jsonSchema` validation is opt-in and weaker by default.

**Scale.** Volumes here (1 row per document, hundreds per document in `tokens`) are nowhere near either system's scale limits - neither would be pushed. The choice is driven by developer ergonomics and correctness primitives, not by scale.

**Production HA.** Locally the POC is a single Postgres container. Production deploys to RDS (or Aurora) Multi-AZ. Failover is ~30–60s on RDS (faster on Aurora); the retry + circuit-breaker behavior in §2.8 turns this into a pause rather than a data-loss event, and the run-fencing mechanism (§2.4) protects against any stale writes a pre-failover worker might attempt on resume.

---

### Local Development

| Dimension | docker-compose (chosen) | Testcontainers only | In-process mocks |
|---|---|---|---|
| Fidelity to production | High (real Kafka, real Postgres) | High | Low |
| Single-command startup | Yes (`./start.sh`) | Only within test suite | Yes, but no end-to-end |
| Supports manual `curl` demo | Yes | No (tests only) | Yes, but fake behavior |
| Integration test story | testcontainers alongside | Native | Needs separate setup |

**Choice: docker-compose for the runtime, testcontainers for integration tests.**

docker-compose stands up the whole stack (Kafka KRaft, PostgreSQL, and the four services) in one command; the stale-message demo runs against real Kafka and real Postgres. Integration tests use testcontainers for ephemeral Kafka/Postgres per suite, isolated from the long-running stack. No LocalStack, no cloud dependencies, no API keys required for infrastructure - only `OPENAI_API_KEY` for the LLM service itself.

---

## 2.2 Data Model

Two tables.

### `documents` - per-document manifest

```sql
CREATE TABLE documents (
    document_id       TEXT PRIMARY KEY,
    current_run_id    UUID NOT NULL,
    status            TEXT NOT NULL
                      CHECK (status IN ('PENDING', 'EXTRACTING', 'CLASSIFYING', 'DONE', 'FAILED')),
    total_tokens      INTEGER,                        -- NULL until NLP completes; state flag for "extraction done"
    nlp_started_at    TIMESTAMPTZ,
    nlp_ended_at      TIMESTAMPTZ,
    llm_started_at    TIMESTAMPTZ,
    llm_ended_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Note: `classified_count` is deliberately **not** a column. It is derived on read from the `tokens` table - see §2.2 "Note on denormalization" below and §3.1 Decision 5 for the tradeoff analysis.

### `tokens` - individual extracted entities

```sql
CREATE TABLE tokens (
    token_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id         TEXT NOT NULL REFERENCES documents(document_id) ON DELETE CASCADE,
    run_id              UUID NOT NULL,
    text                TEXT NOT NULL,
    nlp_label           TEXT NOT NULL,                -- PERSON, ORG, GPE, DATE, ...
    start_char          INTEGER NOT NULL,
    end_char            INTEGER NOT NULL,
    sentence            TEXT,
    llm_classification  TEXT,                         -- NULL until classified
    llm_confidence      TEXT,                         -- high / medium / low
    llm_reasoning       TEXT,
    classified_at       TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Idempotency: re-extraction within the same run is a no-op
    UNIQUE (document_id, run_id, start_char, end_char)
);

CREATE INDEX idx_tokens_doc_run_class      ON tokens(document_id, run_id, llm_classification);
    -- covers the run-scoped status scan: (document_id, run_id) prefix for the JOIN,
    -- with llm_classification trailing so COUNT(*) FILTER (...) stays index-only.
CREATE INDEX idx_tokens_doc_classification ON tokens(document_id, llm_classification);
    -- cross-run filter API (GET /documents/{id}/tokens?classification=PERSON).
CREATE INDEX idx_tokens_doc_nlp_label      ON tokens(document_id, nlp_label);
```

### How the model supports the requirements

**Querying by classification, document, or page:** composite indexes on `(document_id, llm_classification)` and `(document_id, nlp_label)` make the filtering API a single indexed SQL query. Page position is encoded in `start_char`.

**Progress tracking:** `classified_count` is derived on read:

```sql
SELECT d.document_id,
       d.status,
       d.total_tokens,
       COUNT(t.*) FILTER (WHERE t.llm_classification IS NOT NULL) AS classified_count,
       d.nlp_started_at, d.nlp_ended_at,
       d.llm_started_at, d.llm_ended_at
  FROM documents d
  LEFT JOIN tokens t
    ON t.document_id = d.document_id
   AND t.run_id      = d.current_run_id
 WHERE d.document_id = :id
 GROUP BY d.document_id;
```

The `(document_id, run_id, llm_classification)` covering index makes this an index-only scan: `(document_id, run_id)` is the JOIN predicate, and `llm_classification` trailing in the index lets `COUNT(*) FILTER (...)` aggregate without visiting the heap. For documents in the expected size range (tens to hundreds of tokens per run), this is fast enough for status polling without materializing a counter. See §3.1 Decision 5 for the tradeoff analysis.

**Concurrent updates without conflicts:**

- Token inserts are idempotent via `UNIQUE(document_id, run_id, start_char, end_char)` + `ON CONFLICT DO NOTHING`.
- Classification UPDATE uses `WHERE token_id = :id AND llm_classification IS NULL` for first-writer-wins. Redeliveries update zero rows and are silently idempotent (§3.2 Scenario A).
- Run fencing on every write via `AND run_id = :run_id` - stale consumers update zero rows.
- Partition-by-`document_id` at the Kafka level keeps all classification updates for one document on the same consumer.

**Ordering constraint inside the NLP service:** `total_tokens` is the atomic "NLP is done" signal and must be set **last**, after all tokens are inserted *and* all classification messages are published. If set earlier, the LLM service could compare the derived count against an in-flight total and mark the document `DONE` prematurely (§3.2 Scenario B).

**Note on denormalization.** `classified_count` is **not** a column - it's derived on read via `COUNT(*) FILTER (...)`. Materializing it would save status-poll reads at the cost of one extra UPDATE per classification plus drift-reconciliation concerns; the write amplification isn't justified for this workload (see §3.1 Decision 5). `total_tokens` **is** a column because it's a state flag, not a count: its meaning is "NLP finished extraction," which a partial `COUNT(*)` during extraction cannot convey. The LLM service checks `total_tokens IS NOT NULL` to know whether the completion comparison is meaningful.

---

## 2.3 Service Communication

### Architecture Diagram

```mermaid
flowchart LR
    Client([Client])

    subgraph API["API / Orchestrator"]
        APIService[FastAPI REST API<br/>POST /process<br/>GET /status<br/>GET /tokens]
    end

    subgraph Kafka["Kafka KRaft"]
        ExtractionTopic[/"extraction-requests<br/>partitions=3<br/>key=document_id"/]
        ClassificationTopic[/"classification-requests<br/>partitions=6<br/>key=document_id"/]
    end

    subgraph Consumers["Consumer Services"]
        NLPService[NLP Service<br/>spaCy<br/>en_core_web_sm]
        LLMService[LLM Service<br/>OpenAI<br/>GPT-4o-mini]
    end

    subgraph Storage["PostgreSQL"]
        DocsTable[(documents<br/>current_run_id<br/>is source of truth)]
        TokensTable[(tokens<br/>per-token rows)]
    end

    subgraph Observability["Observability"]
        KafkaExporter[Kafka Exporter]
        Prometheus[(Prometheus)]
        Grafana[Grafana<br/>dashboards]
    end

    Client -->|1. POST /process| APIService
    APIService -->|2. bump current_run_id<br/>reset total_tokens<br/>reset timestamps| DocsTable
    APIService -->|3. publish ExtractionRequest| ExtractionTopic

    ExtractionTopic -->|4. consume| NLPService
    NLPService -->|5. check run_id<br/>extract entities<br/>insert tokens| TokensTable
    NLPService -->|6. set nlp_ended_at<br/>set total_tokens| DocsTable
    NLPService -->|7. publish N ClassificationRequests| ClassificationTopic

    ClassificationTopic -->|8. consume| LLMService
    LLMService -->|9. check run_id<br/>call OpenAI<br/>update classification| TokensTable
    LLMService -->|10. set llm_started_at COALESCE<br/>set llm_ended_at when count matches| DocsTable

    Client -->|GET /status<br/>GET /tokens| APIService
    APIService -->|read + COUNT tokens| DocsTable
    APIService -->|read| TokensTable

    Prometheus -.->|scrape /metrics| APIService
    Prometheus -.->|scrape /metrics| NLPService
    Prometheus -.->|scrape /metrics| LLMService
    Prometheus -.->|scrape lag| KafkaExporter
    KafkaExporter -.->|read| Kafka
    Grafana -->|query| Prometheus

    style DocsTable fill:#fff3cd,stroke:#856404
    style ExtractionTopic fill:#d1ecf1,stroke:#0c5460
    style ClassificationTopic fill:#d1ecf1,stroke:#0c5460
    style Prometheus fill:#e2e3e5,stroke:#383d41
    style Grafana fill:#e2e3e5,stroke:#383d41
    style KafkaExporter fill:#e2e3e5,stroke:#383d41
```

### Component Responsibilities

| Component | Responsibility | State owned |
|---|---|---|
| API / Orchestrator | Accepts `POST /process`, generates `run_id`, bumps `current_run_id` on `documents`, publishes initial `ExtractionRequest`. Serves status and token queries. | None - stateless |
| NLP Service | Consumes `extraction-requests`, validates run, runs spaCy, inserts tokens, publishes N `ClassificationRequest` messages | None - stateless |
| LLM Service | Consumes `classification-requests`, validates run, calls OpenAI, updates token classifications, checks completion condition (`COUNT classified == total_tokens`) and marks document `DONE` when satisfied | None - stateless |
| PostgreSQL | Source of truth for document state, run identity, and token data | All persistent state |
| Kafka | Transport for work distribution, partition-ordered per document | Message log (retention-based) |

### Message Contracts

All messages are JSON-serialized, published to Kafka with `key = document_id` for partitioning.

```python
# Pydantic models in libs/shared/messages.py

class ExtractionRequest(BaseModel):
    """Orchestrator -> NLP service."""
    document_id: str
    run_id: UUID
    text: str
    published_at: datetime

class ClassificationRequest(BaseModel):
    """NLP service -> LLM service. One per extracted token."""
    document_id: str
    run_id: UUID
    token_id: UUID
    text: str                    # the entity text, e.g. "Acme Corp"
    nlp_label: str               # spaCy label: PERSON, ORG, GPE, DATE, ...
    sentence: str                # surrounding sentence for LLM context
    start_char: int
    end_char: int
    published_at: datetime
```

**Example - `ClassificationRequest`:**

```json
{
  "document_id": "doc-42",
  "run_id": "8b1e9f3a-4d2c-4a7b-9c1e-6f3a4d2c4a7b",
  "token_id": "c7d2e1f4-9a8b-4c3d-8e5f-2a1b9c3d4e5f",
  "text": "Acme Corp",
  "nlp_label": "ORG",
  "sentence": "John Smith works at Acme Corp, located at 123 Main St.",
  "start_char": 20,
  "end_char": 29,
  "published_at": "2026-04-24T10:15:02Z"
}
```

### REST API

```
POST   /process                           → { document_id, run_id }
GET    /documents/{id}/status             → { status, total_tokens, classified_count, durations }
GET    /documents/{id}/tokens             → paginated, filterable list
         ?classification=PERSON
         &nlp_label=ORG
         &limit=50
         &offset=0
GET    /documents/{id}/tokens.json        → legacy blob format (migration compat)
```

**AuthN/AuthZ.** Out of scope for this design doc and the POC - the API is unauthenticated on `localhost`. In production this sits behind the existing edge auth (JWT / mTLS depending on environment), with `document_id` scoped to a tenant claim on every request. The storage model is tenant-agnostic today; adding `tenant_id` to `documents` and every index prefix is the natural extension.

### Reliable Publishing: Transactional Outbox

Every producer here (API → extraction-requests, NLP → classification-requests) faces the same dual-write problem: a DB commit and a Kafka publish that must either both happen or neither. Doing them in sequence has a failure window - commit succeeds, publish fails, the row claims work is scheduled but no message arrived. The inverse is worse: stale consumers act on work that was never authorized.

Resolution is the transactional outbox pattern:

1. **Write intent locally, atomically.** In the same DB transaction as the state change, write one row per message to an `outbox_events` table:
   ```sql
   CREATE TABLE outbox_events (
       event_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
       topic         TEXT NOT NULL,
       partition_key TEXT NOT NULL,
       payload       JSONB NOT NULL,
       created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
       published_at  TIMESTAMPTZ
   );
   CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;
   ```
2. **Relay asynchronously.** A small relay polls unpublished rows (`SELECT ... FOR UPDATE SKIP LOCKED`), publishes to Kafka, stamps `published_at`. Retries are automatic - the row stays unpublished until a publish succeeds.
3. **Idempotency downstream.** Consumers are already idempotent (§2.2), so at-least-once publish causes no harm.

This eliminates both orphaned-DB-state and phantom-message failure modes without needing a distributed transaction coordinator. The NLP service benefits most: its fan-out of N classification messages per document is exactly where partial publish failures are painful, and the outbox turns "publish 100 mid-crash" into "crash mid-insert, retry, all 100 land." For the POC the relay runs inline (publish immediately after commit), with the outbox rows serving as the recovery log; production uses a dedicated relay.

---

## 2.4 Stale Message Prevention

### The Mechanism

1. **Source of truth:** `documents.current_run_id` - a UUID on each document row.
2. **Run creation:** every call to `POST /process` generates a fresh `run_id` and atomically updates the document:
   ```sql
   UPDATE documents
      SET current_run_id   = :new_run_id,
          status           = 'EXTRACTING',
          total_tokens     = NULL,
          nlp_started_at   = NOW(),
          nlp_ended_at     = NULL,
          llm_started_at   = NULL,
          llm_ended_at     = NULL,
          updated_at       = NOW()
    WHERE document_id = :document_id;
   ```
   For new documents, an `INSERT ... ON CONFLICT (document_id) DO UPDATE` handles both create and restart uniformly.

3. **Message tagging:** every Kafka message carries `run_id` in its payload. This is set when the message is published and never modified.

4. **Consumer-side validation:** every consumer checks before acting:
   ```python
   async def handle_message(msg: ClassificationRequest):
       async with db_session() as session:
           current = await session.scalar(
               "SELECT current_run_id FROM documents WHERE document_id = :id",
               {"id": msg.document_id})
           if current != msg.run_id:
               logger.info("dropping stale message", doc=msg.document_id,
                           msg_run=str(msg.run_id), current=str(current))
               return  # ACK and drop - stale is not a failure
           # ... proceed with classification
   ```

5. **Defense in depth via conditional writes:** even if the staleness check passes but the run flips mid-processing (race between check and write), the final DB update includes `AND current_run_id = :run_id` in the `WHERE` clause. A stale write simply updates zero rows.

### Why This Is Complete

Returning to the three corruption modes from Q1.3:

| Corruption mode (from Q1.3) | How this mechanism prevents it |
|---|---|
| Stale message overwrites newer correct result | Staleness check rejects the message; if it slips through, the conditional `WHERE current_run_id = :run_id` updates zero rows |
| Stale message duplicates completed work | `ON CONFLICT (document_id, run_id, start_char, end_char) DO NOTHING` on token insert; classification update only fires if the row matches the current run |
| Stale message advances state incorrectly | Tokens carry their producing `run_id` in a column; the derived `classified_count` `COUNT(*)` is filtered by `current_run_id`, so tokens from old runs never contribute to progress. Status transitions to `DONE` only when the current-run count matches current-run `total_tokens` |

### Partition Assignment and Static Membership

To make consumer restarts clean:

- **Partition key** = `document_id`: all messages for one document land on one partition, preserving ordering for the fence check.
- **`partition.assignment.strategy = cooperative-sticky`**: killing one consumer only reassigns its partitions, not the whole group's.
- **`group.instance.id`** (static membership): a restarted consumer reclaims its previous partitions without a full rebalance, if it returns within `session.timeout.ms`.
- **`session.timeout.ms = 10000`, `heartbeat.interval.ms = 3000`**: fast failover without GC-pause-induced rebalances.

---

## 2.5 Duration Tracking

Per-document duration (how long did doc-42 take, stage-by-stage) lives on the `documents` row. System-wide performance observability (P99, throughput, cost) is a separate concern, covered in §2.7.

### Timestamps Recorded

Four timestamps on the `documents` row:

| Timestamp | Set by | When |
|---|---|---|
| `nlp_started_at` | API / Orchestrator | `POST /process` publishes the `ExtractionRequest` |
| `nlp_ended_at` | NLP Service | Set with `total_tokens` in one statement, after all tokens inserted and all classification messages published (atomic "NLP done" signal) |
| `llm_started_at` | LLM Service | First classification message picked up for this run |
| `llm_ended_at` | LLM Service | `classified_count == total_tokens` |

### First-Write Semantics for `llm_started_at`

Lock-free first-write via `COALESCE`:

```sql
UPDATE documents
   SET llm_started_at = COALESCE(llm_started_at, NOW())
 WHERE document_id = :document_id
   AND current_run_id = :run_id;
```

Only the first message writes a value; subsequent ones are no-ops.

### Last-Write Semantics for `llm_ended_at` and the `DONE` transition

After each classification, the LLM worker evaluates the completion condition. Partition-by-`document_id` already serializes writes per document, but we want the transition to be idempotent by construction rather than by ordering. One conditional UPDATE does both jobs:

```sql
UPDATE documents d
   SET llm_ended_at = NOW(),
       status       = 'DONE'
 WHERE d.document_id    = :document_id
   AND d.current_run_id = :run_id
   AND d.status         = 'CLASSIFYING'
   AND d.total_tokens IS NOT NULL
   AND d.total_tokens = (
         SELECT COUNT(*) FROM tokens t
          WHERE t.document_id        = d.document_id
            AND t.run_id             = d.current_run_id
            AND t.llm_classification IS NOT NULL
       );
```

Properties:

- **Exactly-once:** `status = 'CLASSIFYING'` predicate ensures the transition happens at most once per run.
- **Fence-safe:** `current_run_id = :run_id` prevents a stale worker from marking a newer run `DONE`.
- **Respects extraction ordering:** `total_tokens IS NOT NULL` + the "set `total_tokens` last" invariant (§2.2) prevent premature completion while NLP is still publishing.
- **No counter to keep in sync:** the subquery uses the same index-only scan as the status API.

### Duration Computation

Exposed via `GET /documents/{id}/status`:

```json
{
  "document_id": "doc-42",
  "status": "DONE",
  "total_tokens": 47,
  "classified_count": 47,
  "durations": {
    "nlp_seconds": 1.23,
    "llm_seconds": 12.47,
    "total_seconds": 13.70
  },
  "timestamps": {
    "nlp_started_at": "2026-04-24T10:15:00.000Z",
    "nlp_ended_at":   "2026-04-24T10:15:01.230Z",
    "llm_started_at": "2026-04-24T10:15:01.250Z",
    "llm_ended_at":   "2026-04-24T10:15:13.720Z"
  }
}
```

Durations are computed on read (`EXTRACT(EPOCH FROM nlp_ended_at - nlp_started_at)`), not stored. This keeps the data model minimal and lets us re-compute with different granularities if needed.

---

## 2.6 Migration Strategy

Migrate from the blob-centric system without downtime or breaking existing consumers.

### Strategy: Dual-Write Gated by Feature Flag, Per-Document Opt-In

**Phase 1 - Shadow mode (week 1).** Deploy the new pipeline alongside the existing one, gated on `NEW_PIPELINE_ENABLED=false`. In shadow mode the new pipeline receives a copy of incoming requests and writes only to Postgres; the legacy pipeline still serves all reads. Validates the new pipeline under real traffic with zero user impact.

**Phase 2 - Legacy-compatible read endpoint (week 2).** Expose `GET /documents/{id}/tokens.json` on the new API, which reconstructs the legacy blob format from Postgres:

```python
@app.get("/documents/{document_id}/tokens.json")
async def legacy_blob_format(document_id: str):
    tokens = await fetch_tokens(document_id)
    return {
        "document_id": document_id,
        "tokens": [{"text": t.text, "classification": t.llm_classification,
                    "page": 1, "sentence": t.sentence} for t in tokens],
    }
```

Legacy consumers now read from the new API while the legacy pipeline still writes blobs. This is the decoupling point.

**Phase 3 - Per-document routing (week 3).** A routing config (explicit allowlist or percentage flag) directs specific documents to the new pipeline. New documents default in; historical documents stay on legacy until explicitly migrated. Roll out 1% → 10% → 50% → 100% as confidence grows.

**Phase 4 - Backfill (week 4+).** One-time job that reads legacy `tokens.json` blobs and inserts into Postgres with a sentinel `run_id = '00000000-...-000000000000'` marking them pre-migration.

**Phase 5 - Decommission.** Once all traffic is on the new pipeline, disable legacy writes. Blob deletion is a separate decision - some customers may have retention obligations that make the blobs the system of record for audit. The safe default is a cold-storage tier (S3 Glacier) with a separate retention policy governing eventual deletion. The compat endpoint stays indefinitely as an API contract.

### Configuration Surface

| Flag | Default | Purpose |
|---|---|---|
| `NEW_PIPELINE_ENABLED` | `false` | Master switch for the new pipeline |
| `NEW_PIPELINE_PERCENT` | `0` | Percentage of new documents routed to the new pipeline |
| `NEW_PIPELINE_DOC_ALLOWLIST` | `[]` | Explicit document IDs forced to new pipeline (for testing) |
| `LEGACY_BLOB_WRITE_ENABLED` | `true` | Controls whether the new pipeline also writes a legacy blob for parity (dual-write mode) |
| `LEGACY_COMPAT_ENDPOINT_ENABLED` | `true` | Controls exposure of `GET /tokens.json` on the new API |

Dual-write mode (`LEGACY_BLOB_WRITE_ENABLED = true`) is a safety net: during the transition, the new pipeline writes both to Postgres and to the legacy blob, so rollback is one flag flip rather than a data migration.

### Handling In-Flight Documents at Cutover

Documents being processed on the legacy pipeline at cutover finish on the legacy pipeline - no mid-flight migration. Future requests for those same documents route through the new pipeline; run-fencing treats them as a fresh run.

---

## 2.7 Observability

### Separation of Concerns

| Concern | Storage | Answers questions like |
|---|---|---|
| Per-document lifecycle state | `documents` row (§2.5 timestamps) | "How long did doc-42 take?" "When did NLP finish for doc-99?" |
| System-wide performance & health | Prometheus + Grafana | "What's P99 LLM latency?" "Is Kafka lag growing?" "What's our $/hour cost?" |

Aggregate metrics don't belong in Postgres (wrong schema shape for time-series), and per-document timestamps don't belong in Prometheus (not queryable per entity). Each belongs where it is.

### Stack: Prometheus + Grafana

Prometheus and Grafana run as docker-compose services alongside Kafka and Postgres. Services expose `/metrics` via `prometheus-fastapi-instrumentator` + `prometheus_client`; Prometheus scrapes every 15s; Kafka lag comes from `kafka-exporter`. Grafana is provisioned-as-code (dashboards in `observability/grafana/dashboards/*.json`, loaded on container start). Production swaps in a managed offering (Amazon Managed Prometheus, Grafana Cloud, Datadog) - the instrumentation surface doesn't change.

### Metrics Exposed

| Metric | Type | Labels | Purpose |
|---|---|---|---|
| `nlp_extraction_duration_seconds` | Histogram | - | P50/P95/P99 NLP latency |
| `nlp_tokens_extracted_total` | Counter | `nlp_label` | Volume of entities extracted, broken down by spaCy label |
| `llm_classification_duration_seconds` | Histogram | `model` | P50/P95/P99 LLM API call latency |
| `llm_api_calls_total` | Counter | `model`, `status` | Success/failure rates |
| `llm_api_errors_total` | Counter | `model`, `error_type` | Rate limit / timeout / 5xx breakdown |
| `llm_input_tokens_total` | Counter | `model` | Input token consumption |
| `llm_output_tokens_total` | Counter | `model` | Output token consumption |
| `llm_cost_usd_total` | Counter | `model` | Computed from token counts × per-model pricing, emitted as a running total |
| `documents_processed_total` | Counter | `status` | Success / failed / stale-dropped per document |
| `stale_messages_dropped_total` | Counter | `service`, `topic` | Effectiveness of run fencing |
| `kafka_consumer_lag` | Gauge | `topic`, `partition`, `group` | Via `kafka-exporter` |
| `http_requests_total` | Counter | `method`, `path`, `status` | Standard FastAPI instrumentation |
| `http_request_duration_seconds` | Histogram | `method`, `path` | Standard FastAPI instrumentation |

### Dashboards

Three dashboards cover the operational questions a human actually asks:

1. **Pipeline Overview** - throughput (docs/min), end-to-end success rate, Kafka lag per topic, stale-message drop rate. One-screen "is the system healthy" view.
2. **Per-Stage Breakdown** - side-by-side NLP and LLM latency histograms, queue depth per topic, tokens/sec per service. Directly answers *"we have no visibility into whether NLP or LLM is the bottleneck."*
3. **LLM Operations & Cost** - API call volume, error-type breakdown, token consumption, running $/hour. Grafana budget alerts fire at a per-hour threshold.

---

## 2.8 Resilience: Retries, Backoff, and Circuit Breakers

Three external dependencies can fail independently: Postgres, Kafka, and the OpenAI API. Each gets the same three-layer handling.

**Layer 1 - Bounded retries with exponential backoff and jitter.** Transient errors (connection reset, 5xx, rate limit) retry up to N times with exponentially increasing delay (200ms → 400ms → 800ms → ...) plus random jitter to avoid thundering herds on shared recovery. Implemented via `tenacity` for the OpenAI client and the asyncpg connection pool's built-in reconnect, with matching config on the Kafka client.

**Layer 2 - Per-dependency circuit breaker.** After N consecutive failures (configurable per dependency - tighter for the DB, looser for the LLM) the breaker opens: new calls fail fast without hitting the dependency, and the consumer stops polling new messages for a cool-off window. This prevents a degraded downstream from turning into a thundering-herd retry storm when it recovers. Half-open probes test recovery with a single request before closing the breaker.

**Layer 3 - Kafka as the durable buffer.** When a consumer's circuit breaker opens, it stops ack'ing messages. Kafka retains them (7-day retention) and redelivers once the consumer returns to healthy. This is what makes "pause, wait, resume" the correct behavior rather than "drop work on the floor" - the queue absorbs the backlog.

The failure scenarios in §3.2 lean on this stack without re-deriving it.