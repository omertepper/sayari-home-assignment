# Part 3: Trade-offs and Edge Cases

## 3.1 Trade-off Analysis

Each entry: the decision, alternatives considered, chosen approach, what we give up. Stack-level choices (Kafka, Postgres, docker-compose) are covered in full in §2.1; the deeper discussion below is on the design patterns built on top of that stack.

### Design decision 1: Run-fencing via DB check vs. broker-native mechanisms

**Alternatives considered:**
- **Kafka transactional producer with epoch bumps:** use Kafka's own producer epoch to fence off messages from a dead producer. The producer's `transactional.id` gets a new epoch on restart, and the broker rejects writes from the old epoch.
- **Message TTLs / per-message expiry:** tag every message with a timestamp and have consumers drop anything older than N seconds.
- **Topic flush / queue drain on restart:** on every new run, drain the classification topic before publishing new messages.
- **DB-based `current_run_id` fence (chosen):** persist the current run ID on the `documents` row, have every consumer validate against it before acting.

**Why the DB-based fence:** the database is already the source of truth for document state - it's where `current_run_id`, `status`, `total_tokens`, and all other run-scoped fields live. Colocating the fence there means there's exactly one authority for "what's the current run for this document." The alternatives each introduce a second coordination surface:

- Kafka transactional producers fence the producer, not the work. A crashed orchestrator's already-enqueued messages are still valid from Kafka's perspective; transactional producers only help if we wrap the entire orchestration in a transaction, which doesn't scale for long-running document processing.
- Message TTLs are a heuristic, not a correctness guarantee. A slow consumer with a 60s TTL could process a message 59s after publication that a restarted orchestrator already considers stale.
- Topic draining requires cooperation from every consumer and breaks the "at least one consumer always running" assumption that makes Kafka useful.

**What we give up:** one extra DB read per message (a `SELECT current_run_id FROM documents WHERE document_id = :id`). This is cheap - the connection pool is already hot, and the read is on the primary key index - but it's not free. At 10k messages/sec sustained, this is 10k extra tiny reads/sec on the DB.

### Design decision 2: At-least-once delivery + idempotent writes vs. exactly-once semantics

**Alternatives considered:**
- **Exactly-once semantics (EOS) via Kafka transactions:** Kafka supports EOS when the input is a Kafka topic, the processing is deterministic, and the output is also a Kafka topic - all tied together in a transaction.
- **At-most-once:** ack-before-process, accepting occasional lost work.
- **At-least-once + idempotent writes (chosen):** ack-after-process, let Kafka redeliver on failures, make downstream writes idempotent so duplicates are no-ops.

**Why at-least-once + idempotency:** Kafka's EOS is real when the entire pipeline is Kafka-to-Kafka. Our pipeline is Kafka → Postgres + OpenAI API. Neither Postgres nor OpenAI participates in Kafka's transaction coordinator, so EOS is architecturally unattainable here regardless of how we configure Kafka. Once we accept that duplicate processing can happen, the question becomes where to handle the duplication - and the answer is clearly at the database layer, using constraints and conditional updates that already exist:

- Token insert: `UNIQUE (document_id, run_id, start_char, end_char)` + `ON CONFLICT DO NOTHING`
- Classification update: `UPDATE ... WHERE llm_classification IS NULL` - only fires once per token; redeliveries update zero rows and are silently idempotent
- No counter to keep in sync: `classified_count` is derived on read from `tokens`, so there is no denormalized state to diverge from the source of truth (see Decision 5)

**What we give up:** two things worth naming explicitly.

*Duplicate work on redelivery.* For the NLP service this is spaCy re-running on the same text (CPU cost, no external API, but non-trivial - see Scenario B). For the LLM service this is a duplicate OpenAI call, which does cost real money. Mitigation: classification cache keyed on `(text, nlp_label, prompt_version)` that short-circuits the LLM call for duplicates. Not in the POC (noted as future work), but the architecture supports it cleanly.

*Reclassification within a run is blocked by design.* The `WHERE llm_classification IS NULL` predicate makes the first classification permanent for the lifetime of the run. If a prompt bug is discovered mid-run, the fix is to start a new run (new `run_id`), which also re-runs extraction - safe but expensive. A cleaner evolution is to add a `prompt_version` column on `tokens` and widen the predicate to `WHERE llm_classification IS NULL OR prompt_version < :new_version`, which lets a targeted reclassification job flip only affected tokens without a full re-run. Not in the POC but worth calling out as the obvious next iteration once prompt iteration cadence picks up.

### Design decision 3: Per-token messages vs. batched messages

**Alternatives considered:**
- **Batch N tokens per Kafka message** (e.g., 20 tokens per `ClassificationBatch` message): fewer messages, fewer broker round-trips, potentially batched LLM calls.
- **Per-document messages** (one message per document, consumer handles all tokens): no message fan-out needed.
- **Per-token messages (chosen):** one Kafka message per extracted token.

**Why per-token:** three reasons, in order of importance.

1. **Idempotency granularity.** With per-token messages, the idempotency key is the token, which matches the unit of work. With batches, a crash mid-batch means partial progress that's harder to reason about - did 14 of 20 succeed? Which 14? Batches with per-token idempotency still work, but the code is materially more complex.
2. **Parallelism.** Per-token messages spread naturally across Kafka partitions and consumer instances. A 500-token document becomes 500 independently schedulable units of work. With batching, parallelism is bounded by batch count, not token count.
3. **Progress granularity.** Classifications land one at a time, giving smooth progress updates for the UI (the derived count `COUNT(*) FILTER (WHERE llm_classification IS NOT NULL)` moves continuously). Batched messages produce step-function progress that looks wrong to users.

**What we give up:** higher Kafka message volume (100 tokens = 100 messages, not 5 batches of 20) and lost opportunity for batched LLM calls, which would reduce per-request overhead. Kafka comfortably handles millions of small messages per second, so message volume isn't a real constraint. LLM batching savings are partially recovered by OpenAI's prompt caching for the system prompt, which dominates the per-request token count for this use case. If the economics ever shift, a batch-aware consumer could coalesce adjacent messages from the same partition - but this is a Phase-2 optimization.

### Design decision 4: Partition by `document_id` vs. round-robin

**Alternatives considered:**
- **Round-robin across all partitions:** maximum parallelism, no ordering guarantees.
- **Partition by `token_id`:** every token gets its own partition assignment, same distribution benefits as round-robin with a key attached.
- **Partition by `document_id` (chosen):** all messages for one document go to the same partition.

**Why partition by `document_id`:** it turns a distributed-systems problem into a local one. All classification messages for doc-42 land on the same partition, which means the same consumer instance. That consumer sees them in order, its token updates for doc-42 don't race against any other consumer, and the stale-message fence check happens against a consistent view of `documents.current_run_id`. Round-robin loses all of this - classification updates for tokens of the same document can happen on different consumer instances simultaneously, forcing us to rely on Postgres row-level locking (which works, but is an extra coordination surface we don't need).

**What we give up:** **hotspot risk.** If one document has 10x the tokens of all others, its partition is a hot spot while others are idle. For this workload - documents of modest, roughly comparable size - this isn't an issue.

The honest caveat: the obvious mitigation (sub-partitioning a very large document across multiple partitions by hashing `(document_id, token_id_bucket)`) **breaks the per-document ordering invariant** that the rest of the design leans on. Spreading one document across partitions means two consumers can race on its completion check and potentially on other per-document operations. Adopting it requires either (a) giving up the single-writer-per-document property and replacing the idempotent `DONE` transition with a row-level lock on `documents`, or (b) using a separate "large documents" topic with explicit serial processing per doc and higher parallelism across docs. Both are real options, neither is free. The POC ships with the simpler single-partition-per-document model; the escalation path is a deliberate design decision, not a drop-in tweak.

### Design decision 5: Derived `classified_count` vs. denormalized counter column

**Alternatives considered for `classified_count`:**
- **Denormalized counter column on `documents`:** increment atomically on each classification.
- **Materialized view refreshed on update:** correct but refresh overhead per write is no better than a direct counter.
- **Derive on read from `tokens` (chosen):** `COUNT(*) FILTER (WHERE llm_classification IS NOT NULL)` at status-read time.

**Why derived on read:** the counter column solves a problem we don't have. Classifications are paid every time (deterministically, one per token NLP extracts); status polls are speculative (zero if no UI polls). For the counter approach to come out ahead, poll × scan must exceed classify × UPDATE - and for the expected workload ("100+ entities per doc", no specified polling cadence), the counter's extra writes are almost all wasted. It also adds:

- **Two representations of the same fact** - classic denormalization drift.
- **`RETURNING 1` coupling** between the classification UPDATE and the counter UPDATE to prevent double-counting on redelivery.
- **A reconciliation job** to correct drift in production.

Deriving on read is cleaner, and the correct default under the principle that **denormalization is an optimization, and optimizations should be paid for with workload data, not anticipated workload**.

**When the tradeoff flips.** Very large documents (tens of thousands of tokens) with aggressive polling (many polls/sec per doc) favor the counter. Mitigations at that point: accept the scan cost with a better covering index; put the counter in a separate table to keep the manifest lean; cache at the application layer. Revisit if the workload changes.

**`total_tokens` is different - it stays as a column** because it's a state flag, not a count. See §2.2 "Note on denormalization" for the correctness argument.

### Design decision 6: Timestamps on `documents` vs. pure metrics

**Alternatives considered:**
- **Pure metrics via Prometheus:** record NLP/LLM durations as histograms, query Prometheus to answer "how long did doc-42 take?"
- **Event log table:** `document_events (document_id, run_id, event_type, occurred_at)` - fully normalized, queryable for any lifecycle question.
- **Timestamps on `documents` row (chosen):** four columns on the manifest, one per stage transition.

**Why timestamps on `documents`:** the spec requires per-document duration as a first-class feature (Part 2 Requirement 4). `GET /status` must return a duration for a specific document, which rules out Prometheus (aggregates, not per-entity lookups). An event log table is a reasonable alternative but overkill for four stable lifecycle events; the columnar approach keeps the API a single-row read.

**What we give up:** schema rigidity - adding new events means columns, not rows. Fine for four stable events; if the event types were expected to grow, the event log table would be right. System-wide performance (P99, throughput, cost) stays in Prometheus - see §2.7.

### Design decision 7: Feature flags for migration vs. big-bang cutover

Covered in §2.6. Gradual per-document routing via flags, dual-write safety net, indefinite legacy compat endpoint. Gives up: a longer migration window and temporary two-pipeline complexity. Gains: rollback is a flag flip, not a data migration.

### Design decision 8: Batch-parallel LLM classify vs. serial per-message processing

**Alternatives considered:**
- **Serial consumer (the original implementation):** one OpenAI call at a time, single-message DB transaction, commit per message. Simple, but throughput is bounded by `1 / openai_latency` per consumer instance — at ~500ms per call, a 600-token document takes ~5 minutes.
- **Semaphore-bounded in-flight, commit-per-task:** spawn one task per message up to a max concurrency limit, each task does its own DB write and Kafka commit. Recovers latency but breaks the single-writer-per-document property and inflates the commit rate.
- **Batch parallel classify + bulk persist + watermark commit (chosen):** read–process–commit in batches. Fill a batch (size N or wait timeout), `asyncio.gather` the OpenAI calls, persist all results in one DB transaction, commit the highest offset per partition once.

**Why batch + watermark:** canonical Kafka consumer pattern with well-understood failure semantics — any error in classify or persist means no commit, so the whole batch redelivers and is made safe by the existing idempotency: stale-drop, `WHERE llm_classification IS NULL` on the token UPDATE, the `WHERE llm_started_at IS NULL` predicate on `START_LLM_SQL`, and the `status='CLASSIFYING'` predicate on `DONE_TRANSITION_SQL`. The single-writer-per-document property is preserved because `partition.assignment.strategy=cooperative-sticky` already keeps all messages for one document on one consumer; bulk persist via one DB transaction reinforces single-writer for that batch's set of unique documents.

**What we give up:**
- A small latency floor of `LLM_BATCH_TIMEOUT_MS` under sparse traffic — the consumer waits up to that many ms after the first message in a batch before processing.
- Head-of-line blocking inside a batch — if one OpenAI call in the batch is slow, the whole batch's persist phase waits for it. Tolerable for typical OpenAI latency variance; pathological cases are bounded by the per-request 30s timeout.
- On any error in the batch, the whole batch redelivers — duplicate OpenAI cost is bounded at `LLM_BATCH_SIZE` per error event. Acceptable for the workload, and the classification cache (Decision 2) would close that gap if it ever matters.

---

## 3.2 Failure Scenarios

Three required scenarios from the spec, each analyzed in terms of: *what happens mechanically, what the architecture's guarantees deliver, what the user sees, what operators see.*

### Scenario A: Classification service crashes after classifying but before acknowledging

**Sequence of events:**
1. LLM consumer receives `ClassificationRequest` for token `t-45` (doc-42, run `r-99`).
2. Fences successfully (`documents.current_run_id == r-99`).
3. Calls OpenAI, receives classification `"COMPANY"`.
4. Writes to Postgres: `UPDATE tokens SET llm_classification = 'COMPANY', classified_at = NOW() WHERE token_id = 't-45' AND llm_classification IS NULL`. Affects 1 row.
5. **Consumer crashes before calling `consumer.commit()`.**

**What Kafka does:** the offset was never committed. A consumer in the same group (restart or sibling) picks up partition ownership, resumes from the last committed offset (before `t-45`), and Kafka redelivers the message.

**What the architecture's guarantees deliver:**

- The redelivered message re-runs the classification (duplicate OpenAI call - unavoidable at-least-once cost).
- Postgres UPDATE is idempotent by predicate: `WHERE llm_classification IS NULL` is now false, so zero rows change. The classification on disk is unchanged.
- No counter to double-increment - `classified_count` is derived on read, so a zero-row UPDATE cannot corrupt progress.
- Consumer commits the offset. Clean.

**What the user sees:** nothing. Status polling returns the same result before and after.

**What operators see:** one extra OpenAI API call for token `t-45`. The `llm_api_calls_total` counter in Prometheus shows one extra call; the application logs record a no-op UPDATE ("classification update touched 0 rows - already classified, likely redelivery"). Not an error, but a signal. If the duplicate rate crosses a threshold (>1% of calls), that's an alertable condition - it suggests consumer instability.

**Why this scenario is clean:** classification state lives in one place (the `tokens` table), and the UPDATE's `WHERE llm_classification IS NULL` predicate makes it self-idempotent. A denormalized counter would have required extra coupling between the classification UPDATE and the counter UPDATE to prevent double-counting - a correctness constraint that deriving on read eliminates (Decision 5 paying off).

### Scenario B: Extraction service crashes after writing some tokens but before publishing all classification messages

**Sequence of events:**
1. NLP consumer receives `ExtractionRequest` for doc-42, run `r-99`.
2. Fences successfully.
3. Runs spaCy, extracts 100 entities.
4. Begins inserting tokens into Postgres. Inserts 60 of them successfully.
5. Begins publishing `ClassificationRequest` messages to Kafka. Publishes 30 of them.
6. **Consumer crashes.**

**The state after the crash:**
- Postgres: 60 tokens present, 40 missing. `documents.total_tokens` is still `NULL` (by design - it's set last, see below).
- Kafka: 30 classification messages in the topic, 70 never published.
- The `ExtractionRequest` offset was not committed.

**What the architecture's guarantees deliver:**

- Kafka redelivers the `ExtractionRequest`. A restarted NLP consumer fences successfully and re-runs spaCy over the same text (deterministic → same 100 entities).
- Token inserts are idempotent via `ON CONFLICT (document_id, run_id, start_char, end_char) DO NOTHING`: 60 already-present no-op, 40 missing insert.
- All 100 classification messages re-publish; the 30 duplicates from Run #1 are handled by Scenario A's idempotency.
- **`documents.total_tokens` is set last**, after all tokens are inserted *and* all classification messages are published. Until it's non-NULL, the LLM service cannot compute the completion check, so the document cannot prematurely transition to `DONE`.

**What the user sees:** a visible delay, then normal progress. Recovery is not free - on a 10k-token document, spaCy re-running is seconds to tens of seconds of CPU, visible as elevated NLP latency. A future optimization would skip re-extraction when `(document_id, run_id)` already has a complete token set, but "complete" needs the same `total_tokens` flag we're trying to set - a chicken-and-egg the POC leaves alone.

**What operators see:** elevated NLP retry rate, duplicate publish timestamps on classification messages. No correctness issue.

**Critical design point - operation ordering inside NLP:**

```
1. Insert all tokens (idempotent via UNIQUE)
2. Publish all classification messages (idempotent downstream)
3. Set total_tokens on the documents row (atomic "I'm done" signal)
4. Commit Kafka offset
```

If `total_tokens` is set before classification messages are published, a race between the final publish and the LLM's completion check could mark the document `DONE` before all classifications are queued.

### Scenario C: Database temporarily unavailable

Postgres becomes unreachable (network, failover, credentials rotation - doesn't matter why).

**Per-layer behavior:**
- **API:** `GET /status` and `POST /process` return 503. Writes fail before publishing to Kafka, so no zombie messages.
- **NLP/LLM consumers:** can't fence or write. Don't ack. Messages stay in Kafka for later redelivery.
- **Kafka:** unaffected. 7-day retention absorbs multi-hour outages without message loss.

**What the architecture's guarantees deliver:**

- No partial writes - Postgres transactions roll back cleanly, so no half-committed state persists across the outage.
- The three-layer resilience stack from §2.8 kicks in: bounded backoff retries, per-dependency circuit breakers that stop polling once failure rate crosses threshold, and Kafka retention as the durable buffer. Half-open probes close the breakers when the DB returns.
- `kafka_consumer_lag` grows during the outage and shrinks after - the primary operational signal.
- For `POST /process`, the outbox (§2.3) makes the DB write all-or-nothing: no window where the client gets success but no Kafka message was produced.

**User impact:** 503 on submitted-during-outage requests (client retries); in-flight documents stall at whatever status they had, then resume when the DB returns. Run-fencing protects against any stale writes from pre-outage messages.

**Operator impact:** DB-error, API-error, consumer-lag alerts fire; dashboards make the cause obvious; recovery is automatic.

**What we give up:** the system is paused during the outage - correct behavior, since pressing forward on a degraded DB would produce inconsistent state. Kafka's 7-day retention bounds how long the outage can last before message loss.

### Other scenarios considered

- **Poison messages:** consumers validate schema on entry; invalid messages go to `classification-requests-dlq` with the validation error, acked on the main topic. `dlq_messages_total > 0` is a page.
- **Slow consumer / OpenAI latency spike:** `max.poll.interval.ms` (5 min) triggers rebalance on stuck consumers; LLM service has a 30s per-request timeout with retries.
- **Kafka broker unavailable:** producers buffer in memory up to a limit, then block. Consumers reconnect. End-user impact mirrors the DB outage case.
- **Concurrent `POST /process` for the same document:** both bump `current_run_id`; the second transaction wins; the first's work is treated as stale and dropped. Latest run always wins - harmless.
- **OpenAI outage or rate-limit storm:** backoff + circuit breaker in the LLM service, same pattern as the DB outage.

---

## 3.3 Observability (beyond §2.7)

The stack, metrics, and dashboards are in §2.7. This section adds the operational angle: what pages vs. what's dashboard-only, and the on-call runbook.

### Alerting: what pages vs. what's dashboard-only

Alerts should be actionable. If the on-call can't do anything about it at 3am, it shouldn't page - it should be a dashboard panel someone looks at in the morning.

| Signal | Threshold | Action |
|---|---|---|
| DB unreachable from any service for >30s | Error rate > 50% | **Page** - active outage |
| Kafka consumer lag on `classification-requests` > 5000 | Sustained 10min | **Page** - pipeline falling behind |
| LLM error rate > 10% sustained | 5min window | **Page** - likely OpenAI outage or bad prompt |
| LLM cost rate > $50/hour | Sustained 10min | **Page** - runaway cost, possible bug or abuse |
| Stale-message drop rate > 100/min | Sustained 5min | **Page** - unusual restart activity, possible bad deploy |
| DLQ messages > 0 | Any | **Page** - message schema drift or bug |
| Any single document stuck in `EXTRACTING` or `CLASSIFYING` for > 30min | - | Dashboard only - investigate next business day |
| NLP p99 latency > 10s | - | Dashboard only - capacity planning signal |
| LLM p99 latency > 30s | - | Dashboard only - model-provider latency drift |
| Consumer rebalance rate elevated | - | Dashboard only - usually benign (deploys, scaling events) |

**How these thresholds get set.** The numbers above are starting points, not truths. The calibration process is: run the system for two weeks to establish a steady-state baseline for each signal (LLM error rate, cost/hr, stale drops/min, lag), set the paging threshold at ~3× the p95 of the baseline, review monthly, and tighten or relax based on page-to-actionable-incident ratio. An alert that pages more than once a week without a real action being taken is re-tuned or demoted to dashboard-only. This is the same discipline that turns "lots of noise" into "the pager means something."

### On-call runbook entries

One paragraph per paging alert, in `docs/runbooks/`:

- **DB unreachable:** check RDS health, VPC routing, credential rotation. Usual resolution: wait for failover, or restart to drop stale connections. In-flight documents auto-resume.
- **Kafka lag on classification-requests:** check LLM error rate first - usual cause is OpenAI, not Kafka. If LLM is healthy, scale up consumer replicas; cooperative-sticky rebalance handles this without downtime.
- **LLM error rate elevated:** check OpenAI status. Provider-side → wait, breaker is doing its job. Our side (bad prompt, schema change) → roll back the LLM deploy.
- **Cost rate alert:** `SELECT document_id, COUNT(*) FROM tokens WHERE created_at > NOW() - INTERVAL '1 hour' GROUP BY document_id ORDER BY 2 DESC LIMIT 10` finds the guilty document - usually a single pathologically large doc or a client misuse.
- **Stale-message drops elevated:** grep logs for `run_id` mismatches. Usual cause: a redeploy caused consumer restarts and clients retried. Persistent elevated rate suggests a `POST /process` idempotency bug.
- **DLQ messages:** read the first DLQ payload. Schema drift or corruption. Fix consumer or roll back the breaking deploy.

### Future work: distributed tracing

Not in the POC but the next observability investment. OpenTelemetry across API → Kafka → NLP → Kafka → LLM → Postgres, exported to Jaeger or Tempo. Current metrics answer "is it healthy" and "which stage is slow in aggregate" but not "where did *this document* spend its time." Mostly configuration work - Python has mature OTel SDKs for FastAPI, `aiokafka`, `asyncpg`, and `openai` - but real enough to belong in a second phase.