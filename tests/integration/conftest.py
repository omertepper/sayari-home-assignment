"""Integration test fixtures.

Spins up an ephemeral Postgres + Kafka via testcontainers, starts the three
services in-process (api lifespan + nlp/llm consumer tasks on the same event
loop), and mocks the OpenAI client so tests never hit the real API.
"""
from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path

import asyncpg
import httpx
import pytest
import pytest_asyncio
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from tests.integration._helpers import asyncpg_url

# testcontainers can't reach Docker -> skip the whole module.
docker = pytest.importorskip("docker")
try:
    docker.from_env().ping()
except Exception as exc:  # pragma: no cover - infra precheck
    pytest.skip(f"Docker daemon unreachable: {exc}", allow_module_level=True)

from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer


_INIT_SQL = (Path(__file__).resolve().parents[2] / "db" / "init.sql").read_text()
_TOPICS = [
    ("extraction-requests", 3),
    ("classification-requests", 6),
    ("extraction-requests-dlq", 1),
    ("classification-requests-dlq", 1),
]


# --- Containers ------------------------------------------------------------

@pytest.fixture(scope="session")
def _postgres():
    with PostgresContainer("postgres:16-alpine", driver="asyncpg") as pg:
        yield pg


@pytest.fixture(scope="session")
def database_url(_postgres) -> str:
    return _postgres.get_connection_url()


@pytest.fixture(scope="session")
def _kafka():
    with KafkaContainer("confluentinc/cp-kafka:7.6.0").with_kraft() as kafka:
        yield kafka


@pytest.fixture(scope="session")
def kafka_bootstrap(_kafka) -> str:
    return _kafka.get_bootstrap_server()


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def _schema_and_topics(database_url, kafka_bootstrap):
    """Apply schema once and create Kafka topics once per session."""
    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        await conn.execute(_INIT_SQL)
    finally:
        await conn.close()

    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    topics = [NewTopic(name, num_partitions=p) for name, p in _TOPICS]
    for fut in admin.create_topics(topics).values():
        # Ignore "already exists" so reruns against a warm cluster are safe.
        try:
            fut.result(timeout=15)
        except Exception as exc:
            if "already exists" not in str(exc).lower():
                raise


# --- Per-test DB reset -----------------------------------------------------

@pytest_asyncio.fixture
async def reset_db(database_url, _schema_and_topics):
    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        await conn.execute(
            "TRUNCATE tokens, outbox_events, documents RESTART IDENTITY CASCADE"
        )
    finally:
        await conn.close()
    yield


@pytest_asyncio.fixture
async def db_conn(database_url, reset_db):
    """Fresh asyncpg connection per test for direct DB assertions."""
    conn = await asyncpg.connect(asyncpg_url(database_url))
    try:
        yield conn
    finally:
        await conn.close()


# --- Mock OpenAI -----------------------------------------------------------

_LABEL_TO_CLASS = {
    "PERSON": "PERSON",
    "ORG": "COMPANY",
    "GPE": "ADDRESS",
    "LOC": "ADDRESS",
    "DATE": "DATE",
}


@pytest.fixture(autouse=True)
def mock_llm_classify(monkeypatch):
    """Replace LlmClient.classify with a deterministic mapping. No network."""

    async def _fake_classify(self, entity_text, sentence, nlp_label):
        return {
            "classification": _LABEL_TO_CLASS.get(nlp_label, "OTHER"),
            "confidence": "high",
            "reasoning": "mocked",
            "input_tokens": 10,
            "output_tokens": 5,
        }

    from services.llm_service import openai_client

    monkeypatch.setattr(openai_client.LlmClient, "classify", _fake_classify)


# --- Services runner -------------------------------------------------------

@pytest_asyncio.fixture
async def services(reset_db, mock_llm_classify, database_url, kafka_bootstrap, monkeypatch):
    """Run api (in-process via httpx) + nlp + llm consumers in this event loop.

    Yields an httpx.AsyncClient bound to the api app. Cancels consumer tasks
    on teardown.
    """
    # Env vars take priority over the repo's .env file in pydantic-settings,
    # so these override the docker-compose-oriented defaults.
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", kafka_bootstrap)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    monkeypatch.setenv("GROUP_INSTANCE_ID", "test-1")

    # Imported here so pydantic-settings sees the env we just set.
    from services.api.main import app
    from services.nlp_service.main import main as nlp_main
    from services.llm_service.main import main as llm_main

    # The consumer main()s install SIGINT/SIGTERM handlers via the running
    # loop — we don't want them to fight pytest's handler. We cancel via
    # task.cancel() instead, so silence add_signal_handler in this loop.
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", lambda *a, **kw: None)

    transport = httpx.ASGITransport(app=app)
    client = httpx.AsyncClient(transport=transport, base_url="http://testserver")

    async with app.router.lifespan_context(app):
        nlp_task = asyncio.create_task(nlp_main(), name="nlp-consumer")
        llm_task = asyncio.create_task(llm_main(), name="llm-consumer")
        try:
            yield client
        finally:
            await client.aclose()
            for t in (nlp_task, llm_task):
                t.cancel()
            for t in (nlp_task, llm_task):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.wait_for(t, timeout=5.0)


@pytest.fixture
def kafka_producer(kafka_bootstrap):
    """Direct-publish producer for stale-message tests."""
    p = Producer({"bootstrap.servers": kafka_bootstrap, "enable.idempotence": True, "acks": "all"})
    yield p
    p.flush(5)
