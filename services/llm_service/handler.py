import time

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import get_current_run_id
from libs.shared.logging import bind_contextvars, get_logger
from libs.shared.messages import ClassificationRequest
from services.llm_service.openai_client import LlmClient
from services.llm_service.prompts import INPUT_USD_PER_1K, OUTPUT_USD_PER_1K
from services.llm_service.queries import (
    DONE_TRANSITION_SQL,
    START_LLM_SQL,
    UPDATE_TOKEN_SQL,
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
                START_LLM_SQL,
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
                UPDATE_TOKEN_SQL,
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

            done_row = (
                await session.execute(
                    DONE_TRANSITION_SQL,
                    {"id": msg.document_id, "rid": msg.run_id},
                )
            ).first()
            if done_row is not None:
                log.info(
                    "done transition",
                    total_tokens=done_row.total_tokens,
                    llm_ended_at=str(done_row.llm_ended_at),
                )

    return True
