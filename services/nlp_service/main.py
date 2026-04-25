import asyncio
import contextlib
import signal

from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

from libs.shared.config import NlpSettings
from libs.shared.db import make_engine, make_session_factory
from libs.shared.kafka import (
    AsyncConsumer,
    AsyncProducer,
    build_consumer_config,
    build_producer_config,
)
from libs.shared.logging import configure_logging, get_logger
from libs.shared.messages import ExtractionRequest
from libs.shared.outbox import relay_loop
from libs.shared.resilience import process_with_retry

from services.nlp_service.handler import handle


TOPIC = "extraction-requests"
DLQ_TOPIC = "extraction-requests-dlq"


async def main() -> None:
    settings = NlpSettings()
    configure_logging(settings.log_level)
    log = get_logger("nlp-service")

    engine = make_engine(settings.database_url)
    session_factory = make_session_factory(engine)

    producer = AsyncProducer(Producer(build_producer_config(settings.kafka_bootstrap)))
    await producer.start()
    # shared outbox table; FOR UPDATE SKIP LOCKED makes concurrent relays safe.
    relay_task = asyncio.create_task(relay_loop(session_factory, producer))

    consumer = Consumer(
        build_consumer_config(
            "nlp-service", settings.group_instance_id, settings.kafka_bootstrap
        )
    )
    consumer.subscribe([TOPIC])
    async_consumer = AsyncConsumer(consumer)

    log.info("nlp-service started", group_instance_id=settings.group_instance_id)

    stopping = False

    def _stop(*_):
        nonlocal stopping
        stopping = True

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)

    # Per-message inline retry via process_with_retry: confluent-kafka's poll()
    # advances client-side position even without commit, so a long-running
    # consumer never sees redelivery without an explicit seek. The helper
    # retries handle() up to max_handler_attempts; persistent failure -> DLQ
    # the original message bytes + commit + move on.
    try:
        while not stopping:
            kmsg = await async_consumer.poll(1.0)
            if kmsg is None:
                continue
            if kmsg.error():
                log.warning("kafka error", error=str(kmsg.error()))
                continue
            try:
                msg = ExtractionRequest.model_validate_json(kmsg.value())
            except ValidationError as e:
                log.error("schema validation failed; sending to DLQ", error=str(e))
                await producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
                await async_consumer.commit(message=kmsg)
                continue

            async def _try_handle(msg=msg, kmsg=kmsg) -> bool:
                await handle(msg, session_factory, producer)
                await async_consumer.commit(message=kmsg)
                return True

            async def _dlq_and_commit(kmsg=kmsg) -> None:
                await producer.produce(DLQ_TOPIC, kmsg.key() or b"", kmsg.value())
                await async_consumer.commit(message=kmsg)

            await process_with_retry(
                process=_try_handle,
                on_dlq=_dlq_and_commit,
                max_attempts=settings.max_handler_attempts,
                label="extraction handler",
            )
    finally:
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task
        await producer.stop()
        await async_consumer.close()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
