import asyncio
import time
from datetime import datetime, timezone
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
    """Process one ExtractionRequest.

    Two transactions:
      - tx 1 (early stale check): SELECT current_run_id FOR UPDATE. If stale,
        return without running spaCy.
      - tx 2 (writes): re-check current_run_id FOR UPDATE under lock; if
        still valid, do all token inserts + outbox enqueues + FINALIZE in the
        same locked transaction. FOR UPDATE serializes against the API's
        run-bump UPSERT — a concurrent POST /process blocks on this row lock
        until tx 2 commits, preventing tokens from being written under a
        run_id that has since been superseded.

    spaCy runs between the transactions (CPU-bound; must not hold a row lock).
    Returns True on success or stale-drop. Re-raises on transient failures so
    the caller does not commit the Kafka offset.
    """
    bind_contextvars(document_id=msg.document_id, run_id=str(msg.run_id))

    async with session_factory() as session:
        async with session.begin():
            current_run_id = await session.scalar(
                SELECT_CURRENT_RUN_FOR_UPDATE_SQL, {"id": msg.document_id}
            )
        if current_run_id != msg.run_id:
            log.info(
                "stale message dropped (early)",
                expected_run_id=str(current_run_id) if current_run_id else None,
                msg_run_id=str(msg.run_id),
            )
            return True

        started = time.monotonic()
        entities = await asyncio.to_thread(extract, msg.text)

        async with session.begin():
            current_run_id = await session.scalar(
                SELECT_CURRENT_RUN_FOR_UPDATE_SQL, {"id": msg.document_id}
            )
            if current_run_id != msg.run_id:
                log.info(
                    "stale message dropped (post-extract)",
                    expected_run_id=str(current_run_id) if current_run_id else None,
                    msg_run_id=str(msg.run_id),
                )
                return True

            now = datetime.now(timezone.utc)
            if entities:
                await session.execute(
                    INSERT_TOKEN_SQL,
                    [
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
                    ],
                )

            # Re-read the canonical token rows: ON CONFLICT DO NOTHING does not
            # return token_ids for already-present rows from a prior redelivery,
            # so we always SELECT to get the authoritative ids.
            result = await session.execute(
                SELECT_TOKENS_SQL,
                {"document_id": msg.document_id, "run_id": msg.run_id},
            )
            rows = result.all()

            await enqueue_many(
                session,
                [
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
                ],
            )

            # LAST in the transaction: the §3.2 Scenario B ordering invariant.
            await session.execute(
                FINALIZE_DOCUMENT_SQL,
                {
                    "n": len(rows),
                    "document_id": msg.document_id,
                    "run_id": msg.run_id,
                },
            )

        duration_ms = int((time.monotonic() - started) * 1000)
        log.info(
            "extraction complete",
            n_entities=len(rows),
            duration_ms=duration_ms,
        )
        return True
