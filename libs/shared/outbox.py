import asyncio
import json
from datetime import datetime, timedelta, timezone
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.kafka import AsyncProducer
from libs.shared.logging import get_logger


log = get_logger("outbox")


_INSERT_SQL = text(
    "INSERT INTO outbox_events (topic, partition_key, payload) "
    "VALUES (:topic, :pk, CAST(:payload AS JSONB)) RETURNING event_id"
)


# No RETURNING: executemany + RETURNING is awkward across drivers, and
# bulk callers don't need the event_ids back.
_BULK_INSERT_SQL = text(
    "INSERT INTO outbox_events (topic, partition_key, payload) "
    "VALUES (:topic, :pk, CAST(:payload AS JSONB))"
)


_CLAIM_SQL = text(
    """
    SELECT event_id, topic, partition_key, payload
      FROM outbox_events
     WHERE published_at IS NULL
       AND (claimed_at IS NULL OR claimed_at < :cutoff)
     ORDER BY created_at
     LIMIT :batch_size
     FOR UPDATE SKIP LOCKED
    """
)


_MARK_CLAIMED_SQL = text(
    "UPDATE outbox_events SET claimed_at = :claimed_at WHERE event_id = ANY(:ids)"
)


_MARK_PUBLISHED_SQL = text(
    "UPDATE outbox_events SET published_at = NOW() WHERE event_id = :event_id"
)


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
        _INSERT_SQL,
        {"topic": topic, "pk": partition_key, "payload": payload_json},
    )
    return row.scalar_one()


async def enqueue_many(
    session: AsyncSession,
    rows: list[tuple[str, str, dict | str]],
) -> None:
    """Bulk-insert N outbox rows in one executemany. Caller commits.

    Each tuple is (topic, partition_key, payload). Use this instead of a loop
    over enqueue() for fan-out paths (e.g. the NLP service publishing one
    classification per token) — one round-trip vs N.
    """
    if not rows:
        return
    params = [
        {
            "topic": topic,
            "pk": pk,
            "payload": payload if isinstance(payload, str) else json.dumps(payload),
        }
        for topic, pk, payload in rows
    ]
    await session.execute(_BULK_INSERT_SQL, params)


async def _mark_published(session: AsyncSession, event_id: UUID) -> None:
    """Wrapper around the published_at UPDATE so tests can monkeypatch the
    publish-mark step independently to simulate a crash between produce and
    mark."""
    await session.execute(_MARK_PUBLISHED_SQL, {"event_id": event_id})


async def relay_loop(
    session_factory: async_sessionmaker[AsyncSession],
    producer: AsyncProducer,
    *,
    batch_size: int = 50,
    idle_sleep: float = 0.2,
    stale_claim_seconds: float = 60.0,
) -> None:
    """Outbox relay split into three phases per row to keep DB lock windows
    short and isolate broker latency from API outbox writes:

      Phase A (one short tx): SELECT unclaimed-or-stale rows FOR UPDATE
        SKIP LOCKED; stamp claimed_at on each; commit. The rows are now
        reserved for this relay but no row locks are held.
      Phase B (no tx): for each claimed row, await producer.produce(...).
      Phase C (one tx per row): _mark_published stamps published_at = NOW().

    If the relay crashes (or _mark_published raises) between phase B and C,
    the row stays claimed but unpublished. After stale_claim_seconds elapses,
    phase A picks it up again and re-publishes — at-least-once at the Kafka
    layer, consumers handle duplicates via the existing idempotency
    mechanisms (run-fence + WHERE-IS-NULL UPDATE predicates).
    """
    while True:
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=stale_claim_seconds)
        async with session_factory() as session:
            async with session.begin():
                result = await session.execute(
                    _CLAIM_SQL, {"cutoff": cutoff, "batch_size": batch_size}
                )
                rows = result.all()
                if not rows:
                    await asyncio.sleep(idle_sleep)
                    continue
                await session.execute(
                    _MARK_CLAIMED_SQL,
                    {
                        "claimed_at": datetime.now(timezone.utc),
                        "ids": [row.event_id for row in rows],
                    },
                )

        # Phase B (no tx): parallel produce — librdkafka serializes per
        # partition_key internally, so this is safe and dramatically faster
        # than awaiting acks one at a time.
        async def _produce_one(row):
            payload_str = (
                row.payload if isinstance(row.payload, str) else json.dumps(row.payload)
            )
            await producer.produce(row.topic, row.partition_key, payload_str)
            return row.event_id

        results = await asyncio.gather(
            *(_produce_one(row) for row in rows),
            return_exceptions=True,
        )
        successful_ids: list = []
        for row, result in zip(rows, results):
            if isinstance(result, Exception):
                log.error(
                    "outbox publish failed; row will retry after stale-claim timeout",
                    event_id=str(row.event_id),
                    error=str(result),
                )
            else:
                successful_ids.append(result)

        # Phase C (one tx for the whole batch — Issue 2 spec allowed
        # "per row, or batched"; batched saves N-1 commit round-trips).
        if successful_ids:
            try:
                async with session_factory() as session:
                    async with session.begin():
                        for event_id in successful_ids:
                            await _mark_published(session, event_id)
            except Exception:
                log.exception(
                    "outbox mark failed; rows will retry after stale-claim timeout",
                )
