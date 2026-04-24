# Architectural Analysis: Known Issues Q&A

## Question 1.1

> Identify and explain the architectural problems with the current system. For each problem:
> - Describe the issue
> - Explain the symptoms users/operators would experience
> - Identify the root cause

### Problem 1: Document processed as a single atomic unit of work

- **Issue:** The pipeline treats an entire document as one indivisible job rather than decomposing it into independently processable units.
- **Symptoms:** Timeouts on documents over 10,000 tokens; no partial progress is visible; large documents disproportionately impact end-to-end latency.
- **Root cause:** Without decomposition into per-token (or per-chunk) work, per-document wall-clock time grows unbounded with document size and eventually exceeds any fixed runtime budget — Lambda's 15-minute cap, API Gateway's 29-second limit, ALB idle timeouts, LLM provider request timeouts. There is no architectural ceiling on how long a single document can take.

### Problem 2: Blob-centric state management

- **Issue:** `tokens.json` serves simultaneously as the working state, the system of record, and the query interface.
- **Symptoms:** Dashboard latency scales linearly with document size; the UI must download megabytes to display 10 items; pagination and filtering are impossible.
- **Root cause:** Conflation of *storage of record* with *query layer*. Blob storage is designed for whole-object writes and has no primitives for per-record conditional updates; range reads exist but don't help when the consumer needs to filter or paginate by arbitrary fields. A proper database (PostgreSQL, MongoDB) should sit in front of — or replace — the blob for queryable state. (The duplicate-classification symptom reported by the team is a related consequence, but its deeper cause is the absence of run fencing, covered in Q1.3.)

### Problem 3: Tight coupling through shared storage

- **Issue:** Services communicate by reading and writing the same blob rather than through an explicit contract.
- **Symptoms:** Changes to the blob's schema or write cadence require coordinated deploys across NLP, LLM, and orchestrator; services cannot evolve independently; local development is effectively impossible without a functioning blob store (see Problem 5); adding a new consumer (e.g., analytics, audit log) means adding yet another reader of the same blob.
- **Root cause:** The services share a data structure instead of exchanging messages. In a properly decoupled design, each service owns its data and publishes events with a stable contract — consumers depend on the contract, not on each other's internal state. Shared-storage coupling is a distributed-monolith pattern: the blob is the integration point, and every service is implicitly coupled to every other service's assumptions about it.

### Problem 4: No observability between pipeline stages

- **Issue:** Operators cannot tell whether NLP or LLM is the bottleneck.
- **Symptoms:** Slow end-to-end processing with no way to diagnose where time is spent; no way to answer operational questions like "is NLP falling behind, or is LLM the slow stage?"; guesswork when scaling.
- **Root cause:** The system exposes only end-to-end document latency, which is the sum of unknowns. There are no per-stage metrics (duration, queue depth, throughput, error rate) and no correlation IDs linking a document's journey across services. Distributed tracing and structured per-stage timestamps are prerequisites for answering capacity and performance questions.

### Problem 5: Cloud-coupled development environment

- **Issue:** Engineers must deploy to a shared cloud environment to test changes.
- **Symptoms:** Slow iteration; difficulty reproducing bugs; risk of affecting production during testing.
- **Root cause:** Services have hard dependencies on cloud infrastructure (S3, SQS, Bedrock) with no local equivalents (LocalStack, MinIO, mocked LLM responses), and no dedicated staging environment. A mature setup needs both: local for the fast edit→run→debug loop that covers ~90% of changes, and staging for validating real-cloud behavior (IAM, quotas, model output) that local mocks cannot reproduce.

### Problem 6: Opaque progress tracking

- **Issue:** Only "processing" or "done" states exist.
- **Symptoms:** Users have no ETA, no partial results, and no ability to detect stalls. Operators cannot distinguish "making steady progress" from "wedged."
- **Root cause:** Progress is derived from a terminal state flag rather than from aggregated per-unit completion counts. Once work is decomposed into independently tracked units (Problem 1), `completed / total` progress falls out naturally from counting rows in a database.

---

## Question 1.2

> The current system uses a "blob-centric read/modify/write" pattern where the LLM service downloads the entire JSON, modifies it, and writes it back. Analyze this pattern in terms of:
> - Concurrency and race conditions
> - Scalability limitations
> - Failure recovery
> - Cost (I/O, bandwidth, latency)

### Concurrency and race conditions

The severity depends on whether multiple workers operate on the same blob concurrently — which the task doesn't explicitly specify. Two cases:

- **Parallel workers:** textbook lost-update. Two workers download `tokens.json`, each adds its classifications, whichever writes second overwrites the first. S3's read-after-write consistency doesn't protect against concurrent modifications; conditional writes (`If-Match` with ETag) or external locking are required.
- **Serialized workers:** no classic races, but a worker that crashes mid-write or a retry that overlaps leftover in-flight work produces the same conflicting-write symptom.

Either way, the pattern is unsafe by construction — it relies on ambient serialization the architecture doesn't enforce, or on coordination primitives that aren't in use. The reported "duplicate or conflicting classifications after crash" symptom is consistent with both cases. The fix is to move off the blob-modify pattern entirely, not to add locking on top of it.

### Scalability limitations

Throughput is bounded by blob size, not by worker count. Ten workers processing the same JSON each download the full blob, modify a tiny slice, and re-upload the full blob — most of the I/O is wasted on unchanged content. Worse, safe parallel execution is impossible due to the races above, so workers end up serialized, negating horizontal scaling. Maximum throughput approximates `blob_size / (download + process + upload time)`, and no amount of added compute helps.

### Failure recovery

If a worker crashes between download and upload, in-memory changes are lost. S3 uploads are atomic per object so the blob itself isn't left half-written, but any completed-but-unwritten work disappears.

The deeper problem: three sources of truth diverge on crash — the queue (what will be redelivered), the worker's in-memory state (what was classified but not yet written), and the blob (what has been persisted). After a crash none agree. The queue redelivers messages for completed-but-unpersisted work and for work never started; the blob reflects neither. Recovery requires reprocessing from scratch, reintroducing the duplicate-classification problem. Operators also can't determine which tokens completed before the crash vs. which were lost.

The fix requires per-token persistent state (a database row per token, or Kafka offsets per partition) so a restarted worker can resume from the last known-good state.

### Cost: I/O, bandwidth, latency

The fundamental problem: S3 charges per request and per GB transferred, so costs scale with `num_operations × blob_size` rather than `num_operations × delta_size`. Every write rewrites the entire blob regardless of how small the delta is, so the cost impact is driven by write frequency:

- **Once per document (batch write at end):** cheapest, but a mid-processing crash loses everything and there's no incremental progress visibility.
- **Per chunk or per classification:** cost multiplies by chunk/token count. For a large document this becomes tens of GB of I/O for a payload of a few megabytes.

Per-write latency includes two full network round-trips plus full JSON serialization, pushing each operation from milliseconds to seconds. The fact that duplicate classifications are a visible symptom suggests writes happen frequently enough for races to occur, so the system is likely operating toward the expensive end of this spectrum.

---

## Question 1.3

> When an orchestration process crashes and restarts, explain:
> - What is a "stale" or "zombie" message?
> - How can stale messages corrupt system state?
> - Provide a concrete example showing how a stale message from a crashed run could cause incorrect data

### What is a stale message?

A stale (or "zombie") message is one produced by a now-dead execution — the original orchestrator that enqueued it has crashed, restarted, or been superseded, but the message was already in the queue and will still be delivered. The consumer has no inherent way to know the work it represents is obsolete.

### How stale messages corrupt state

When a consumer processes a stale message as if valid, it writes results into shared state. Those writes may overwrite newer correct results from the restarted run, duplicate completed work, advance counters or state machines prematurely (e.g., marking a job "done"), or trigger downstream side effects (notifications, billing) for cancelled work.

### Concrete example

Consider an orchestrator processing document `doc-42`:

1. Orchestrator A enqueues 100 chunk-classification messages for `doc-42`. In the current system, messages carry `document_id` but no run identifier.
2. Workers process 30 messages, writing classifications into `tokens.json`.
3. Orchestrator A crashes before finishing. The remaining 70 messages remain in the queue.
4. A supervisor restarts the orchestration. Because there is no run identifier, the restarted orchestrator has no way to distinguish "in-flight work from the previous run" from "work that was never started" — it simply re-enqueues processing for `doc-42`, and the queue now contains stale messages from the crashed run mixed with fresh messages from the new run.
5. Between the crash and the restart, the classification *prompt was updated* (a bug fix). Workers consume messages with no way to distinguish them, so some tokens get classified with the old prompt (stale) and others with the new prompt (fresh). The final `tokens.json` is an inconsistent mix of two prompt versions.
6. Worse: a stale message for token #45 arrives *after* the new run has already correctly classified token #45. The worker blindly overwrites the correct result with the outdated one.

### Resolution pattern

Attach a `run_id` (or `epoch` / `fencing_token`) to every message, and persist the "current valid run" for each document in an authoritative store. Workers validate before writing — if the message's `run_id` doesn't match the document's current run, discard. This is the fencing-token pattern from Kleppmann's write-up on distributed locks, and from Kafka's transactional producer epoch bumps on rebalance. Part 2 develops the specific mechanism.