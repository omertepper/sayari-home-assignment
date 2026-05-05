import asyncio
import json
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import OutboxEvent
from libs.shared.kafka import AsyncProducer
from libs.shared.logging import get_logger


log = get_logger("outbox")


def _to_payload_str(payload: dict | str) -> str:
    return payload if isinstance(payload, str) else json.dumps(payload)


def _to_payload_dict(payload: dict | str) -> dict:
    return payload if isinstance(payload, dict) else json.loads(payload)


async def enqueue(
    session: AsyncSession,
    topic: str,
    partition_key: str,
    payload: dict | str,
) -> UUID:
    """Insert one outbox row in the caller's transaction. Returns event_id.

    The caller commits — the outbox row lives or dies with the surrounding state change.
    """
    event = OutboxEvent(
        event_id=uuid4(),
        topic=topic,
        partition_key=partition_key,
        payload=_to_payload_dict(payload),
        created_at=datetime.now(timezone.utc),
    )
    session.add(event)
    return event.event_id


async def enqueue_many(
    session: AsyncSession,
    rows: list[tuple[str, str, dict | str]],
) -> None:
    """Bulk-insert N outbox rows. Caller commits.

    Each tuple is (topic, partition_key, payload). Use this instead of a loop
    over enqueue() for fan-out paths (e.g. the NLP service publishing one
    classification per token) — session.add_all flushes as one batch insert.
    """
    if not rows:
        return
    now = datetime.now(timezone.utc)
    session.add_all(
        OutboxEvent(
            event_id=uuid4(),
            topic=topic,
            partition_key=partition_key,
            payload=_to_payload_dict(payload),
            created_at=now,
        )
        for topic, partition_key, payload in rows
    )


async def _mark_published(session: AsyncSession, event_id: UUID) -> None:
    """Load the event and stamp published_at via attribute mutation.

    Wrapped in its own function so tests can monkeypatch the publish-mark step
    to simulate a crash between produce and mark.
    """
    event = await session.get(OutboxEvent, event_id)
    if event is not None:
        event.published_at = datetime.now(timezone.utc)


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

      Phase A (one short tx): SELECT unclaimed-or-stale OutboxEvent rows
        FOR UPDATE SKIP LOCKED, then one bulk UPDATE to stamp claimed_at on
        all of them. Bulk UPDATE keeps the lock window short — per-instance
        attribute mutation would flush as N individual UPDATEs.
      Phase B (no tx): for each claimed event, await producer.produce(...).
      Phase C (one tx for the batch): load each event by id and stamp
        published_at via attribute mutation.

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
                stmt = (
                    select(OutboxEvent)
                    .where(
                        OutboxEvent.published_at.is_(None),
                        (OutboxEvent.claimed_at.is_(None))
                        | (OutboxEvent.claimed_at < cutoff),
                    )
                    .order_by(OutboxEvent.created_at)
                    .limit(batch_size)
                    .with_for_update(skip_locked=True)
                )
                events: list[OutboxEvent] = list((await session.scalars(stmt)).all())
                if events:
                    await session.execute(
                        update(OutboxEvent)
                        .where(
                            OutboxEvent.event_id.in_([e.event_id for e in events])
                        )
                        .values(claimed_at=datetime.now(timezone.utc))
                        .execution_options(synchronize_session=False)
                    )

        if not events:
            await asyncio.sleep(idle_sleep)
            continue

        # Phase B (no tx): parallel produce — librdkafka serializes per
        # partition_key internally, so this is safe and dramatically faster
        # than awaiting acks one at a time. Events are detached after the
        # commit above; expire_on_commit=False keeps their attributes usable.
        async def _produce_one(event: OutboxEvent) -> UUID:
            await producer.produce(
                event.topic, event.partition_key, _to_payload_str(event.payload)
            )
            return event.event_id

        results = await asyncio.gather(
            *(_produce_one(e) for e in events),
            return_exceptions=True,
        )
        successful_ids: list[UUID] = []
        for event, result in zip(events, results):
            if isinstance(result, Exception):
                log.error(
                    "outbox publish failed; row will retry after stale-claim timeout",
                    event_id=str(event.event_id),
                    error=str(result),
                )
            else:
                successful_ids.append(result)

        # Phase C: one tx for the whole batch — saves N-1 commit round-trips
        # vs. per-row tx. _mark_published is still called per event so tests
        # can monkeypatch it to simulate a crash on a single mark.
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
