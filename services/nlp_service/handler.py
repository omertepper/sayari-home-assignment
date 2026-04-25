import asyncio
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.kafka import AsyncProducer
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest, ExtractionRequest
from libs.shared.outbox import enqueue_many
from services.nlp_service.extractor import extract
from services.nlp_service.queries import (
    FINALIZE_DOCUMENT_SQL,
    INSERT_TOKEN_SQL,
    SELECT_CURRENT_RUN_FOR_UPDATE_SQL,
    SELECT_TOKENS_SQL,
)


log = get_logger("nlp-service")


async def handle(
    msg: ExtractionRequest,
    session_factory: async_sessionmaker[AsyncSession],
    producer: AsyncProducer,
) -> bool:
    """Process one ExtractionRequest. Two transactions with spaCy in between
    (CPU-bound; must not hold a row lock):

      tx 1 — short-lived early stale check (avoids wasting spaCy on stale msgs).
      spaCy — CPU work outside any DB transaction.
      tx 2 — re-fence under FOR UPDATE, then atomic inserts + outbox + finalize
             (see _persist_extraction). The row lock serializes against the
             API's run-bump UPSERT.

    Returns True on success or stale-drop. Re-raises on transient failures so
    the caller does not commit the Kafka offset.
    """
    bind_contextvars(document_id=msg.document_id, run_id=str(msg.run_id))

    if not await _is_current_run(msg, session_factory, when="early"):
        return True

    started = time.monotonic()
    entities = await asyncio.to_thread(extract, msg.text)

    n_entities = await _persist_extraction(msg, entities, session_factory)
    if n_entities is None:
        return True

    log.info(
        "extraction complete",
        n_entities=n_entities,
        duration_ms=int((time.monotonic() - started) * 1000),
    )
    return True


async def _is_current_run(
    msg: ExtractionRequest,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    when: str,
) -> bool:
    """FOR UPDATE fence-check in its own short transaction."""
    async with session_factory() as session:
        async with session.begin():
            current = await session.scalar(
                SELECT_CURRENT_RUN_FOR_UPDATE_SQL, {"id": msg.document_id}
            )
    if current != msg.run_id:
        log.info(
            f"stale message dropped ({when})",
            expected_run_id=str(current) if current else None,
            msg_run_id=str(msg.run_id),
        )
        return False
    return True


async def _persist_extraction(
    msg: ExtractionRequest,
    entities: list[dict[str, Any]],
    session_factory: async_sessionmaker[AsyncSession],
) -> int | None:
    """Re-fence under FOR UPDATE, then in the same transaction: bulk insert
    tokens, re-read canonical rows, bulk-enqueue classifications, and FINALIZE
    the document. Returns the token count, or None if the run is now stale."""
    async with session_factory() as session:
        async with session.begin():
            current = await session.scalar(
                SELECT_CURRENT_RUN_FOR_UPDATE_SQL, {"id": msg.document_id}
            )
            if current != msg.run_id:
                log.info(
                    "stale message dropped (post-extract)",
                    expected_run_id=str(current) if current else None,
                    msg_run_id=str(msg.run_id),
                )
                return None

            now = datetime.now(timezone.utc)
            if entities:
                await session.execute(
                    INSERT_TOKEN_SQL, _token_rows(msg, entities, now)
                )

            # Re-read canonical token rows: ON CONFLICT DO NOTHING does not
            # return token_ids for already-present rows from a prior redelivery,
            # so we always SELECT to get the authoritative ids.
            result = await session.execute(
                SELECT_TOKENS_SQL,
                {"document_id": msg.document_id, "run_id": msg.run_id},
            )
            rows = result.all()

            await enqueue_many(session, _classification_messages(msg, rows, now))

            # LAST in the transaction: the §3.2 Scenario B ordering invariant.
            await session.execute(
                FINALIZE_DOCUMENT_SQL,
                {
                    "n": len(rows),
                    "document_id": msg.document_id,
                    "run_id": msg.run_id,
                },
            )

        return len(rows)


def _token_rows(
    msg: ExtractionRequest,
    entities: list[dict[str, Any]],
    now: datetime,
) -> list[dict[str, Any]]:
    return [
        {
            "token_id": uuid4(),
            "document_id": msg.document_id,
            "run_id": msg.run_id,
            "text": ent["text"],
            "nlp_label": ent["nlp_label"],
            "start_char": ent["start_char"],
            "end_char": ent["end_char"],
            "sentence": ent["sentence"],
            "created_at": now,
        }
        for ent in entities
    ]


def _classification_messages(
    msg: ExtractionRequest,
    rows: list[Any],
    now: datetime,
) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (
            "classification-requests",
            msg.document_id,
            ClassificationRequest(
                document_id=msg.document_id,
                run_id=msg.run_id,
                token_id=row.token_id,
                text=row.text,
                nlp_label=row.nlp_label,
                sentence=row.sentence or "",
                start_char=row.start_char,
                end_char=row.end_char,
                published_at=now,
            ).model_dump(mode="json"),
        )
        for row in rows
    ]
