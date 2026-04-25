import asyncio
import time
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import get_current_run_id
from libs.shared.kafka import AsyncProducer
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest, ExtractionRequest
from libs.shared.outbox import enqueue
from services.nlp_service.extractor import extract
from services.nlp_service.queries import (
    FINALIZE_DOCUMENT_SQL,
    INSERT_TOKEN_SQL,
    SELECT_TOKENS_SQL,
)


log = get_logger("nlp-service")


async def handle(
    msg: ExtractionRequest,
    session_factory: async_sessionmaker[AsyncSession],
    producer: AsyncProducer,
) -> bool:
    """Process one ExtractionRequest.

    Returns True on success or stale-drop (caller commits the Kafka offset in
    both cases — stale messages are not retryable). Re-raises on transient
    failures so the caller does not commit and Kafka redelivers.
    """
    bind_contextvars(document_id=msg.document_id, run_id=str(msg.run_id))

    async with session_factory() as session:
        async with session.begin():
            current_run_id = await get_current_run_id(session, msg.document_id)
        if current_run_id != msg.run_id:
            log.info(
                "stale message dropped",
                expected_run_id=str(current_run_id) if current_run_id else None,
                msg_run_id=str(msg.run_id),
            )
            return True

        started = time.monotonic()
        entities = await asyncio.to_thread(extract, msg.text)

        async with session.begin():
            now = datetime.now(timezone.utc)
            for ent in entities:
                await session.execute(
                    INSERT_TOKEN_SQL,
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
                    },
                )

            # Re-read the canonical token rows: ON CONFLICT DO NOTHING does not
            # return token_ids for already-present rows from a prior redelivery,
            # so we always SELECT to get the authoritative ids.
            result = await session.execute(
                SELECT_TOKENS_SQL,
                {"document_id": msg.document_id, "run_id": msg.run_id},
            )
            rows = result.all()

            for row in rows:
                payload = ClassificationRequest(
                    document_id=msg.document_id,
                    run_id=msg.run_id,
                    token_id=row.token_id,
                    text=row.text,
                    nlp_label=row.nlp_label,
                    sentence=row.sentence or "",
                    start_char=row.start_char,
                    end_char=row.end_char,
                    published_at=now,
                ).model_dump(mode="json")
                await enqueue(
                    session, "classification-requests", msg.document_id, payload
                )

            # LAST in the transaction: the §3.2 Scenario B ordering invariant.
            # If this UPDATE were committed before the outbox INSERTs, the LLM
            # service could see total_tokens set and a partial classified_count
            # equal to it, prematurely marking the document DONE. Because the
            # UPDATE shares this transaction with all enqueue() calls, both the
            # outbox rows and total_tokens become visible atomically.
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
