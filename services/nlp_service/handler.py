import asyncio
import time
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, AsyncSession

from libs.shared.kafka import AsyncProducer
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest, ExtractionRequest
from libs.shared.outbox import enqueue
from libs.shared.db import get_current_run_id

from services.nlp_service.extractor import extract


_INSERT_TOKEN_SQL = text(
    """
    INSERT INTO tokens (
        token_id, document_id, run_id, text, nlp_label,
        start_char, end_char, sentence, created_at
    )
    VALUES (
        :token_id, :document_id, :run_id, :text, :nlp_label,
        :start_char, :end_char, :sentence, :created_at
    )
    ON CONFLICT (document_id, run_id, start_char, end_char) DO NOTHING
    """
)

_SELECT_TOKENS_SQL = text(
    """
    SELECT token_id, text, nlp_label, start_char, end_char, sentence
      FROM tokens
     WHERE document_id = :document_id AND run_id = :run_id
     ORDER BY start_char
    """
)

# total_tokens IS NULL makes this idempotent on Kafka redelivery: a re-run of
# the same handle() will skip the UPDATE if total_tokens was already set by the
# previous attempt. A fresh POST /process resets total_tokens to NULL via the
# API's run-bump UPSERT, so this predicate doesn't block legitimate new runs.
_FINALIZE_DOCUMENT_SQL = text(
    """
    UPDATE documents
       SET total_tokens  = :n,
           nlp_ended_at  = NOW(),
           status        = 'CLASSIFYING',
           updated_at    = NOW()
     WHERE document_id     = :document_id
       AND current_run_id  = :run_id
       AND total_tokens IS NULL
    """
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
                    _INSERT_TOKEN_SQL,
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
                _SELECT_TOKENS_SQL,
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
                _FINALIZE_DOCUMENT_SQL,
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
