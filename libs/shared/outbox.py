import asyncio
import json
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.kafka import AsyncProducer


async def enqueue(
    session: AsyncSession,
    topic: str,
    partition_key: str,
    payload: dict | str,
) -> UUID:
    """Insert one outbox row in the caller's transaction. Returns event_id.

    The caller commits — the outbox row lives or dies with the surrounding state change.
    """
    payload_json = payload if isinstance(payload, str) else json.dumps(payload)
    row = await session.execute(
        text(
            "INSERT INTO outbox_events (topic, partition_key, payload) "
            "VALUES (:topic, :pk, CAST(:payload AS JSONB)) RETURNING event_id"
        ),
        {"topic": topic, "pk": partition_key, "payload": payload_json},
    )
    return row.scalar_one()


async def relay_loop(
    session_factory: async_sessionmaker[AsyncSession],
    producer: AsyncProducer,
    *,
    batch_size: int = 50,
    idle_sleep: float = 0.2,
) -> None:
    """Polls outbox_events for unpublished rows, claims with FOR UPDATE SKIP LOCKED,
    publishes to Kafka, stamps published_at. Runs forever until cancelled."""
    select_sql = text(
        "SELECT event_id, topic, partition_key, payload "
        "FROM outbox_events "
        "WHERE published_at IS NULL "
        "ORDER BY created_at "
        "LIMIT :batch_size "
        "FOR UPDATE SKIP LOCKED"
    )
    update_sql = text(
        "UPDATE outbox_events SET published_at = NOW() WHERE event_id = :event_id"
    )

    while True:
        async with session_factory() as session:
            async with session.begin():
                result = await session.execute(select_sql, {"batch_size": batch_size})
                rows = result.all()
                if not rows:
                    await asyncio.sleep(idle_sleep)
                    continue
                for row in rows:
                    payload_str = (
                        row.payload
                        if isinstance(row.payload, str)
                        else json.dumps(row.payload)
                    )
                    await producer.produce(row.topic, row.partition_key, payload_str)
                    await session.execute(update_sql, {"event_id": row.event_id})
