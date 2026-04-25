import asyncio
import contextlib
import signal
from collections.abc import AsyncIterator
from dataclasses import dataclass

from confluent_kafka import Consumer, Producer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.config import BaseAppSettings
from libs.shared.db import make_engine, make_session_factory
from libs.shared.kafka import (
    AsyncConsumer,
    AsyncProducer,
    build_consumer_config,
    build_producer_config,
)
from libs.shared.logging import configure_logging
from libs.shared.outbox import relay_loop


@dataclass(slots=True, frozen=True)
class ConsumerRuntime:
    session_factory: async_sessionmaker[AsyncSession]
    producer: AsyncProducer
    consumer: AsyncConsumer
    stopping: asyncio.Event


@contextlib.asynccontextmanager
async def consumer_runtime(
    settings: BaseAppSettings,
    *,
    group_id: str,
    topics: list[str],
    spawn_relay: bool = False,
) -> AsyncIterator[ConsumerRuntime]:
    """Set up the standard consumer-service infrastructure (logging, engine,
    session factory, Kafka producer + consumer, SIGINT/SIGTERM handlers,
    optional outbox relay) and yield a bundle. Tear everything down in
    reverse order on exit."""
    configure_logging(settings.log_level)

    engine = make_engine(settings.database_url)
    session_factory = make_session_factory(engine)

    producer = AsyncProducer(Producer(build_producer_config(settings.kafka_bootstrap)))
    await producer.start()

    relay_task: asyncio.Task | None = None
    if spawn_relay:
        relay_task = asyncio.create_task(relay_loop(session_factory, producer))

    consumer = Consumer(
        build_consumer_config(group_id, settings.group_instance_id, settings.kafka_bootstrap)
    )
    consumer.subscribe(topics)
    async_consumer = AsyncConsumer(consumer)

    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stopping.set)

    try:
        yield ConsumerRuntime(
            session_factory=session_factory,
            producer=producer,
            consumer=async_consumer,
            stopping=stopping,
        )
    finally:
        if relay_task is not None:
            relay_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await relay_task
        await producer.stop()
        await async_consumer.close()
        await engine.dispose()
