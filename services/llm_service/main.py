import asyncio
import signal
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Message, Producer, TopicPartition
from pydantic import ValidationError

from libs.shared.config import LlmSettings
from libs.shared.db import make_engine, make_session_factory
from libs.shared.kafka import (
    AsyncConsumer,
    AsyncProducer,
    build_consumer_config,
    build_producer_config,
)
from libs.shared.logging import configure_logging, get_logger
from libs.shared.messages import ClassificationRequest
from libs.shared.resilience import CircuitBreaker

from services.llm_service.handler import classify_only, persist_classifications
from services.llm_service.openai_client import LlmClient


log = get_logger("llm-service")


async def _fill_batch(
    consumer: AsyncConsumer,
    producer: AsyncProducer,
    settings: LlmSettings,
) -> list[tuple[ClassificationRequest, Message]]:
    """Block on the first message; then collect more until LLM_BATCH_SIZE or
    LLM_BATCH_TIMEOUT_MS elapses. Schema-invalid messages go to DLQ + commit
    inline (they never enter the returned batch).

    Returns [] when the initial poll returns nothing — lets the main loop
    re-check the stop flag without blocking forever.
    """
    batch: list[tuple[ClassificationRequest, Message]] = []

    while not batch:
        kmsg = await consumer.poll(1.0)
        if kmsg is None:
            return []
        if kmsg.error():
            log.warning("kafka error", error=str(kmsg.error()))
            continue
        try:
            msg = ClassificationRequest.model_validate_json(kmsg.value())
            batch.append((msg, kmsg))
        except ValidationError as e:
            log.error("schema validation failed; sending to DLQ", error=str(e))
            await producer.produce(
                "classification-requests-dlq", kmsg.key() or b"", kmsg.value()
            )
            await consumer.commit(message=kmsg)

    deadline = time.monotonic() + settings.llm_batch_timeout_ms / 1000.0
    while len(batch) < settings.llm_batch_size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        kmsg = await consumer.poll(min(remaining, 0.1))
        if kmsg is None:
            continue
        if kmsg.error():
            continue
        try:
            msg = ClassificationRequest.model_validate_json(kmsg.value())
            batch.append((msg, kmsg))
        except ValidationError as e:
            log.error("schema validation failed; sending to DLQ", error=str(e))
            await producer.produce(
                "classification-requests-dlq", kmsg.key() or b"", kmsg.value()
            )
            await consumer.commit(message=kmsg)

    return batch


async def _process_batch(
    batch: list[tuple[ClassificationRequest, Message]],
    consumer: AsyncConsumer,
    session_factory,
    llm_client: LlmClient,
) -> bool:
    """Read–process–commit-per-batch. Returns True on success (offsets
    committed), False on failure (caller manages retry counter / DLQ).

    - Why batching: parallel I/O on OpenAI (asyncio.gather over classify_only),
      one DB transaction per batch keeps the documents row single-writer per
      document, one watermark commit per partition is the canonical Kafka
      consumer pattern.
    - Failure semantics: any error in classify or persist -> no commit ->
      entire batch redelivers on the next poll. Idempotency (stale-drop +
      WHERE llm_classification IS NULL + START_LLM_SQL llm_started_at IS NULL
      predicate + DONE_TRANSITION_SQL status='CLASSIFYING' predicate) makes
      duplicates safe no-ops.
    - Tradeoff knobs: LLM_BATCH_SIZE controls fan-out; LLM_BATCH_TIMEOUT_MS
      is the latency floor under sparse traffic.
    """
    if not batch:
        return True

    # Captured before classify so llm_started_at reflects when LLM processing
    # actually began for this batch — not the persist-transaction start time.
    batch_started_at = datetime.now(timezone.utc)

    # IMPORTANT: classify_only must NOT call bind_contextvars — context vars
    # set in one gathered coroutine bleed into all the others (asyncio.gather
    # doesn't isolate contexts). Pass document_id/run_id as explicit log kwargs.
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
        # stale: nothing to persist; covered by watermark commit if no errors.

    if classified:
        try:
            await persist_classifications(
                classified, session_factory, batch_started_at=batch_started_at
            )
        except Exception:
            log.exception("persist failed; will redeliver entire batch")
            return False

    if has_error:
        return False

    watermarks: dict[tuple[str, int], int] = {}
    for _, kmsg in batch:
        key = (kmsg.topic(), kmsg.partition())
        if kmsg.offset() > watermarks.get(key, -1):
            watermarks[key] = kmsg.offset()
    tps = [TopicPartition(t, p, off + 1) for (t, p), off in watermarks.items()]
    await consumer.commit(offsets=tps)
    return True


async def _dlq_and_commit_batch(
    batch: list[tuple[ClassificationRequest, Message]],
    consumer: AsyncConsumer,
    producer: AsyncProducer,
) -> None:
    """Publish every batch message to the DLQ topic and commit the watermark
    so the consumer makes progress past the poison batch."""
    for _, kmsg in batch:
        await producer.produce(
            "classification-requests-dlq", kmsg.key() or b"", kmsg.value()
        )
    watermarks: dict[tuple[str, int], int] = {}
    for _, kmsg in batch:
        key = (kmsg.topic(), kmsg.partition())
        if kmsg.offset() > watermarks.get(key, -1):
            watermarks[key] = kmsg.offset()
    tps = [TopicPartition(t, p, off + 1) for (t, p), off in watermarks.items()]
    await consumer.commit(offsets=tps)


async def main() -> None:
    settings = LlmSettings()
    configure_logging(settings.log_level)

    engine = make_engine(settings.database_url)
    session_factory = make_session_factory(engine)

    # §2.8: looser thresholds for the LLM than the DB.
    breaker = CircuitBreaker(failure_threshold=10, reset_timeout_seconds=30)
    llm_client = LlmClient(
        api_key=settings.openai_api_key,
        model=settings.openai_model,
        breaker=breaker,
    )

    # Producer is for DLQ-only direct publishes; llm-service has no outbox.
    producer = AsyncProducer(Producer(build_producer_config(settings.kafka_bootstrap)))
    await producer.start()

    consumer = Consumer(
        build_consumer_config(
            "llm-service", settings.group_instance_id, settings.kafka_bootstrap
        )
    )
    consumer.subscribe(["classification-requests"])
    async_consumer = AsyncConsumer(consumer)

    log.info(
        "llm-service started",
        group_instance_id=settings.group_instance_id,
        batch_size=settings.llm_batch_size,
        batch_timeout_ms=settings.llm_batch_timeout_ms,
    )

    stopping = False

    def _stop(*_):
        nonlocal stopping
        stopping = True

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)

    # Inline batch retry: confluent-kafka's poll() advances client-side
    # position even without commit, so a long-running consumer never sees
    # redelivery without an explicit seek. We retry the same batch in-place
    # up to max_handler_attempts; persistent failure -> DLQ every message in
    # the batch + commit watermark + move on. Per the spec's simpler option:
    # any one offset crossing the threshold takes the whole batch to DLQ.
    try:
        while not stopping:
            batch = await _fill_batch(async_consumer, producer, settings)
            if not batch:
                continue

            attempt = 0
            while True:
                success = await _process_batch(
                    batch, async_consumer, session_factory, llm_client
                )
                if success:
                    break
                attempt += 1
                if attempt >= settings.max_handler_attempts:
                    log.error(
                        "batch failed too many times; sending all to DLQ",
                        batch_size=len(batch),
                        attempts=attempt,
                    )
                    await _dlq_and_commit_batch(batch, async_consumer, producer)
                    break
                log.warning("batch failed; retrying", attempt=attempt)
                await asyncio.sleep(1.0)
    finally:
        await producer.stop()
        await async_consumer.close()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
