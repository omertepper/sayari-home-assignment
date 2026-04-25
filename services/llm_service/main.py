import asyncio
import signal

from confluent_kafka import Consumer, Producer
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

from services.llm_service.handler import handle
from services.llm_service.openai_client import LlmClient


async def main() -> None:
    settings = LlmSettings()
    configure_logging(settings.log_level)
    log = get_logger("llm-service")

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

    log.info("llm-service started", group_instance_id=settings.group_instance_id)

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
                msg = ClassificationRequest.model_validate_json(kmsg.value())
            except ValidationError as e:
                log.error("schema validation failed; sending to DLQ", error=str(e))
                await producer.produce(
                    "classification-requests-dlq", kmsg.key() or b"", kmsg.value()
                )
                await async_consumer.commit(kmsg)
                continue
            try:
                await handle(msg, session_factory, llm_client)
                await async_consumer.commit(kmsg)
            except Exception:
                log.exception("handler failed; will redeliver")
                # Don't commit — Kafka redelivers. Brief pause to avoid hot loop.
                await asyncio.sleep(1.0)
    finally:
        await producer.stop()
        await async_consumer.close()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
