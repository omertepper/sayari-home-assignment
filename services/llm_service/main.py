import asyncio
import time
from datetime import datetime, timezone

from confluent_kafka import Message, TopicPartition
from pydantic import ValidationError

from libs.shared.config import LlmSettings
from libs.shared.kafka import AsyncConsumer, AsyncProducer
from libs.shared.logging import get_logger
from libs.shared.messages import ClassificationRequest
from libs.shared.resilience import CircuitBreaker, process_with_retry
from libs.shared.runtime import consumer_runtime

from services.llm_service.handler import classify_only, persist_classifications
from services.llm_service.openai_client import LlmClient


log = get_logger("llm-service")


TOPIC = "classification-requests"
DLQ_TOPIC = "classification-requests-dlq"


async def _parse_or_dlq(
    kmsg: Message,
    producer: AsyncProducer,
    consumer: AsyncConsumer,
) -> ClassificationRequest | None:
    """Parse a Kafka message into a ClassificationRequest. On schema-validation
    failure, send the raw payload to the DLQ topic and commit the offset;
    return None so the caller skips it."""
    try:
        return ClassificationRequest.model_validate_json(kmsg.value())
    except ValidationError as e:
        log.error("schema validation failed; sending to DLQ", error=str(e))
        await producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
        await consumer.commit(message=kmsg)
        return None


def _compute_watermark_tps(
    batch: list[tuple[ClassificationRequest, Message]],
) -> list[TopicPartition]:
    """Highest offset+1 per (topic, partition) across the batch — the standard
    Kafka watermark commit shape."""
    watermarks: dict[tuple[str, int], int] = {}
    for _, kmsg in batch:
        key = (kmsg.topic(), kmsg.partition())
        if kmsg.offset() > watermarks.get(key, -1):
            watermarks[key] = kmsg.offset()
    return [TopicPartition(t, p, off + 1) for (t, p), off in watermarks.items()]


async def _fill_batch(
    consumer: AsyncConsumer,
    producer: AsyncProducer,
    settings: LlmSettings,
) -> list[tuple[ClassificationRequest, Message]]:
    """Block on the first valid message; then top up until LLM_BATCH_SIZE or
    LLM_BATCH_TIMEOUT_MS elapses. Schema-invalid messages are DLQ'd + committed
    inline by _parse_or_dlq and never enter the batch.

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
        msg = await _parse_or_dlq(kmsg, producer, consumer)
        if msg is not None:
            batch.append((msg, kmsg))

    deadline = time.monotonic() + settings.llm_batch_timeout_ms / 1000.0
    while len(batch) < settings.llm_batch_size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        kmsg = await consumer.poll(min(remaining, 0.1))
        if kmsg is None or kmsg.error():
            continue
        msg = await _parse_or_dlq(kmsg, producer, consumer)
        if msg is not None:
            batch.append((msg, kmsg))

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
      entire batch redelivers on the next poll. Idempotency layers (stale-
      drop on run fence; bulk Token UPDATE with WHERE llm_classification IS
      NULL; in-Python `if doc.llm_started_at is None` and `if doc.status ==
      'CLASSIFYING'` checks under FOR UPDATE) make duplicates safe no-ops.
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

    await consumer.commit(offsets=_compute_watermark_tps(batch))
    return True


async def _dlq_and_commit_batch(
    batch: list[tuple[ClassificationRequest, Message]],
    consumer: AsyncConsumer,
    producer: AsyncProducer,
) -> None:
    """Publish every batch message to the DLQ topic and commit the watermark
    so the consumer makes progress past the poison batch."""
    for _, kmsg in batch:
        await producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
    await consumer.commit(offsets=_compute_watermark_tps(batch))


def _build_llm_client(settings: LlmSettings) -> LlmClient:
    # §2.8: looser thresholds for the LLM than the DB.
    breaker = CircuitBreaker(failure_threshold=10, reset_timeout_seconds=30)
    return LlmClient(
        api_key=settings.openai_api_key,
        model=settings.openai_model,
        breaker=breaker,
    )


async def main() -> None:
    settings = LlmSettings()
    log = get_logger("llm-service")
    llm_client = _build_llm_client(settings)

    async with consumer_runtime(
        settings,
        group_id="llm-service",
        topics=[TOPIC],
        spawn_relay=False,
    ) as rt:
        log.info(
            "llm-service started",
            group_instance_id=settings.group_instance_id,
            batch_size=settings.llm_batch_size,
            batch_timeout_ms=settings.llm_batch_timeout_ms,
        )

        while not rt.stopping.is_set():
            batch = await _fill_batch(rt.consumer, rt.producer, settings)
            if not batch:
                continue

            await process_with_retry(
                process=lambda b=batch: _process_batch(
                    b, rt.consumer, rt.session_factory, llm_client
                ),
                on_dlq=lambda b=batch: _dlq_and_commit_batch(
                    b, rt.consumer, rt.producer
                ),
                max_attempts=settings.max_handler_attempts,
                label="batch",
            )


if __name__ == "__main__":
    asyncio.run(main())
