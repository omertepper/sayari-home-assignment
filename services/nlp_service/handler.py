import asyncio
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import Document, Token
from libs.shared.kafka import AsyncProducer
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest, ExtractionRequest
from libs.shared.outbox import enqueue_many
from services.nlp_service.extractor import extract
from services.nlp_service.queries import INSERT_TOKEN_SQL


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


async def _load_doc_if_current(
    session: AsyncSession,
    msg: ExtractionRequest,
    *,
    when: str,
) -> Document | None:
    """Load Document under FOR UPDATE; return it if current_run_id matches the
    message, else log a stale-drop and return None."""
    doc = await session.get(Document, msg.document_id, with_for_update=True)
    if doc is None or doc.current_run_id != msg.run_id:
        log.info(
            f"stale message dropped ({when})",
            expected_run_id=str(doc.current_run_id) if doc else None,
            msg_run_id=str(msg.run_id),
        )
        return None
    return doc


async def _is_current_run(
    msg: ExtractionRequest,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    when: str,
) -> bool:
    async with session_factory() as session:
        async with session.begin():
            return (await _load_doc_if_current(session, msg, when=when)) is not None


async def _persist_extraction(
    msg: ExtractionRequest,
    entities: list[dict[str, Any]],
    session_factory: async_sessionmaker[AsyncSession],
) -> int | None:
    """Re-fence under FOR UPDATE, then in the same transaction: bulk insert
    tokens, re-read canonical Token instances, bulk-enqueue classifications,
    and finalize the document via attribute mutation. Returns the token count,
    or None if the run is now stale."""
    async with session_factory() as session:
        async with session.begin():
            doc = await _load_doc_if_current(session, msg, when="post-extract")
            if doc is None:
                return None

            now = datetime.now(timezone.utc)
            if entities:
                # ON CONFLICT DO NOTHING is the idempotency mechanism for Kafka
                # redelivery — a redelivered NLP message finds the same (doc,
                # run, span) rows already present and skips them silently.
                # Postgres-specific; no ORM unit-of-work equivalent.
                await session.execute(
                    INSERT_TOKEN_SQL, _token_rows(msg, entities, now)
                )

            # Re-read canonical Token instances: ON CONFLICT DO NOTHING does
            # not return token_ids for already-present rows from a prior
            # redelivery, so we always SELECT to get the authoritative ids.
            tokens: list[Token] = list(
                (
                    await session.scalars(
                        select(Token)
                        .where(
                            Token.document_id == msg.document_id,
                            Token.run_id == msg.run_id,
                        )
                        .order_by(Token.start_char)
                    )
                ).all()
            )

            await enqueue_many(
                session, _classification_messages(msg, tokens, now)
            )

            # LAST in the transaction: the §3.2 Scenario B ordering invariant.
            # `total_tokens is None` is the Kafka-redelivery idempotency check;
            # holding FOR UPDATE on the Document row makes the Python-side
            # check safe against concurrent writers.
            if doc.total_tokens is None:
                doc.total_tokens = len(tokens)
                doc.nlp_ended_at = now
                doc.status = "CLASSIFYING"
                doc.updated_at = now

        return len(tokens)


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
    tokens: list[Token],
    now: datetime,
) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (
            "classification-requests",
            msg.document_id,
            ClassificationRequest(
                document_id=msg.document_id,
                run_id=msg.run_id,
                token_id=t.token_id,
                text=t.text,
                nlp_label=t.nlp_label,
                sentence=t.sentence or "",
                start_char=t.start_char,
                end_char=t.end_char,
                published_at=now,
            ).model_dump(mode="json"),
        )
        for t in tokens
    ]
