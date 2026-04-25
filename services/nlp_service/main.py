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

from services.nlp_service.handler import handle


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
    consumer.subscribe(["extraction-requests"])
    async_consumer = AsyncConsumer(consumer)

    log.info("nlp-service started", group_instance_id=settings.group_instance_id)

    stopping = False

    def _stop(*_):
        nonlocal stopping
        stopping = True

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)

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
                await producer.produce(
                    "extraction-requests-dlq", kmsg.key() or b"", kmsg.value()
                )
                await async_consumer.commit(kmsg)
                continue
            try:
                await handle(msg, session_factory, producer)
                await async_consumer.commit(kmsg)
            except Exception:
                log.exception("handler failed; will redeliver")
                # Don't commit — Kafka will redeliver. Brief pause before next
                # poll to avoid a hot retry loop on persistent failures.
                await asyncio.sleep(1.0)
    finally:
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task
        await producer.stop()
        await async_consumer.close()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
