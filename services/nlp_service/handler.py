import asyncio
import time
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from sqlalchemy import func, select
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
    """Process one chunk of an ExtractionRequest. Two transactions with spaCy
    in between (CPU-bound; must not hold a row lock):

      tx 1 — short-lived early stale check (avoids wasting spaCy on stale msgs).
      spaCy — CPU work outside any DB transaction.
      tx 2 — re-fence under FOR UPDATE, then atomic inserts + outbox + per-chunk
             progress (see _persist_chunk). The row lock serializes against the
             API's run-bump UPSERT and against other chunks of the same doc.

    Returns True on success, stale-drop, or chunk redelivery. Re-raises on
    transient failures so the caller does not commit the Kafka offset.
    """
    bind_contextvars(
        document_id=msg.document_id,
        run_id=str(msg.run_id),
        chunk_index=msg.chunk_index,
    )

    if not await _is_current_run(msg, session_factory, when="early"):
        return True

    started = time.monotonic()
    entities = await asyncio.to_thread(extract, msg.text)
    # Remap chunk-local offsets to document-global.
    for e in entities:
        e["start_char"] += msg.start_char
        e["end_char"] += msg.start_char

    n_entities = await _persist_chunk(msg, entities, session_factory)
    if n_entities is None:
        return True

    log.info(
        "chunk extraction complete",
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


async def _persist_chunk(
    msg: ExtractionRequest,
    entities: list[dict[str, Any]],
    session_factory: async_sessionmaker[AsyncSession],
) -> int | None:
    """Re-fence under FOR UPDATE, then in the same transaction: insert tokens
    for this chunk, enqueue classifications, and append chunk_index to
    processed_chunk_indices. If this is the last chunk, finalize the NLP
    phase. Returns the chunk's token count, or None if stale or a duplicate."""
    async with session_factory() as session:
        async with session.begin():
            doc = await _load_doc_if_current(session, msg, when="post-extract")
            if doc is None:
                return None

            if msg.chunk_index in doc.processed_chunk_indices:
                log.info(
                    "chunk redelivery; skipping",
                    processed_count=len(doc.processed_chunk_indices),
                )
                return None

            now = datetime.now(timezone.utc)
            if entities:
                # ON CONFLICT DO NOTHING is a belt-and-suspenders against
                # token redelivery within a chunk; the chunk_index check
                # above is the primary chunk-level idempotency.
                await session.execute(
                    INSERT_TOKEN_SQL, _token_rows(msg, entities, now)
                )

            # Re-read tokens for THIS chunk's range only — enqueueing
            # classifications for the whole doc would re-enqueue earlier
            # chunks' tokens on every chunk.
            chunk_end = msg.start_char + len(msg.text)
            tokens: list[Token] = list(
                (
                    await session.scalars(
                        select(Token)
                        .where(
                            Token.document_id == msg.document_id,
                            Token.run_id == msg.run_id,
                            Token.start_char >= msg.start_char,
                            Token.start_char < chunk_end,
                        )
                        .order_by(Token.start_char)
                    )
                ).all()
            )

            await enqueue_many(
                session, _classification_messages(msg, tokens, now)
            )

            # Mark this chunk processed. Reassign (don't append in-place) so
            # SQLAlchemy detects the ARRAY change and emits an UPDATE.
            doc.processed_chunk_indices = list(doc.processed_chunk_indices) + [
                msg.chunk_index
            ]
            doc.updated_at = now

            # NLP→CLASSIFYING transition: only the chunk that completes the
            # set finalizes the phase. Other chunks just bump the array.
            if len(doc.processed_chunk_indices) == doc.total_chunks:
                doc.total_tokens = await session.scalar(
                    select(func.count())
                    .select_from(Token)
                    .where(
                        Token.document_id == msg.document_id,
                        Token.run_id == msg.run_id,
                    )
                )
                doc.nlp_ended_at = now
                doc.status = "CLASSIFYING"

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
