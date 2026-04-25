import asyncio
from contextlib import asynccontextmanager

from confluent_kafka import Producer
from fastapi import FastAPI

from libs.shared.config import ApiSettings
from libs.shared.db import make_engine, make_session_factory
from libs.shared.kafka import AsyncProducer, build_producer_config
from libs.shared.logging import configure_logging, get_logger
from libs.shared.outbox import relay_loop
from services.api.routes import router


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = ApiSettings()
    configure_logging(settings.log_level)
    log = get_logger("api")

    engine = make_engine(settings.database_url)
    session_factory = make_session_factory(engine)
    producer = AsyncProducer(Producer(build_producer_config(settings.kafka_bootstrap)))
    await producer.start()
    # shared outbox table; FOR UPDATE SKIP LOCKED makes concurrent relays safe.
    relay_task = asyncio.create_task(relay_loop(session_factory, producer))

    app.state.engine = engine
    app.state.session_factory = session_factory
    app.state.producer = producer
    app.state.relay_task = relay_task
    log.info("api.lifespan.started")

    try:
        yield
    finally:
        relay_task.cancel()
        try:
            await relay_task
        except asyncio.CancelledError:
            pass
        await producer.stop()
        await engine.dispose()
        log.info("api.lifespan.stopped")


app = FastAPI(lifespan=lifespan)
app.include_router(router)
