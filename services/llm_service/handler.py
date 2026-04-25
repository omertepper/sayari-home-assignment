import time

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import get_current_run_id
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest

from services.llm_service.openai_client import LlmClient
from services.llm_service.prompts import (
    INPUT_USD_PER_1K,
    OUTPUT_USD_PER_1K,
)


# §2.5 First-write llm_started_at via COALESCE.
_START_LLM_SQL = text(
    """
    UPDATE documents
       SET llm_started_at = COALESCE(llm_started_at, NOW()),
           updated_at = NOW()
     WHERE document_id = :id
       AND current_run_id = :rid
    """
)

# §3.1 Decision 2: WHERE llm_classification IS NULL is the idempotency
# mechanism — a redelivered message updates zero rows.
_UPDATE_TOKEN_SQL = text(
    """
    UPDATE tokens
       SET llm_classification = :c,
           llm_confidence = :cf,
           llm_reasoning = :r,
           classified_at = NOW()
     WHERE token_id = :tid
       AND run_id = :rid
       AND llm_classification IS NULL
    """
)

# §2.5 DONE transition (verbatim). status='CLASSIFYING' makes this at-most-once-per-run.
_DONE_TRANSITION_SQL = text(
    """
    UPDATE documents d
       SET llm_ended_at = NOW(),
           status       = 'DONE',
           updated_at   = NOW()
     WHERE d.document_id    = :id
       AND d.current_run_id = :rid
       AND d.status         = 'CLASSIFYING'
       AND d.total_tokens IS NOT NULL
       AND d.total_tokens = (
             SELECT COUNT(*) FROM tokens t
              WHERE t.document_id        = d.document_id
                AND t.run_id             = d.current_run_id
                AND t.llm_classification IS NOT NULL
           )
    """
)


log = get_logger("llm-service")


async def handle(
    msg: ClassificationRequest,
    session_factory: async_sessionmaker[AsyncSession],
    llm_client: LlmClient,
) -> bool:
    """Process one ClassificationRequest. Returns True on success (caller commits
    Kafka offset), False on stale-drop (caller still commits)."""
    bind_contextvars(document_id=msg.document_id, run_id=str(msg.run_id))

    async with session_factory() as session:
        # Fence-check read needs its own explicit transaction; without it,
        # SQLAlchemy's autobegin collides with the session.begin() below
        # (InvalidRequestError: A transaction is already begun).
        async with session.begin():
            current_run_id = await get_current_run_id(session, msg.document_id)
        if current_run_id != msg.run_id:
            log.info(
                "stale message dropped",
                expected_run_id=str(current_run_id) if current_run_id else None,
                msg_run_id=str(msg.run_id),
            )
            return True
        async with session.begin():
            await session.execute(
                _START_LLM_SQL,
                {"id": msg.document_id, "rid": msg.run_id},
            )

    started = time.monotonic()
    try:
        result = await llm_client.classify(msg.text, msg.sentence, msg.nlp_label)
    except Exception as e:
        log.error("classification error", error_type=type(e).__name__, error=str(e))
        raise

    duration_ms = int((time.monotonic() - started) * 1000)
    usd = (
        result["input_tokens"] * INPUT_USD_PER_1K / 1000
        + result["output_tokens"] * OUTPUT_USD_PER_1K / 1000
    )
    log.info(
        "classification call",
        model=llm_client.model,
        duration_ms=duration_ms,
        input_tokens=result["input_tokens"],
        output_tokens=result["output_tokens"],
        usd=usd,
    )

    async with session_factory() as session:
        async with session.begin():
            update_result = await session.execute(
                _UPDATE_TOKEN_SQL,
                {
                    "c": result["classification"],
                    "cf": result["confidence"],
                    "r": result["reasoning"],
                    "tid": msg.token_id,
                    "rid": msg.run_id,
                },
            )

            if update_result.rowcount == 0:
                log.info("duplicate redelivery, no-op", token_id=str(msg.token_id))
                return True

            done_result = await session.execute(
                _DONE_TRANSITION_SQL,
                {"id": msg.document_id, "rid": msg.run_id},
            )
            if done_result.rowcount == 1:
                total = await session.scalar(
                    text("SELECT total_tokens FROM documents WHERE document_id = :id"),
                    {"id": msg.document_id},
                )
                log.info("done transition", total_tokens=total)

    return True
