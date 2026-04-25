import time
from datetime import datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import get_current_run_id
from libs.shared.logging import get_logger
from libs.shared.messages import ClassificationRequest
from services.llm_service.openai_client import LlmClient
from services.llm_service.prompts import INPUT_USD_PER_1K, OUTPUT_USD_PER_1K
from services.llm_service.queries import (
    DONE_TRANSITION_SQL,
    START_LLM_SQL,
    UPDATE_TOKEN_SQL,
)


log = get_logger("llm-service")


async def classify_only(
    msg: ClassificationRequest,
    session_factory: async_sessionmaker[AsyncSession],
    llm_client: LlmClient,
) -> dict[str, Any]:
    """Phase 2 of the batched consumer: fence-check + OpenAI call. No DB writes.

    Returns one of:
      - {"kind": "stale"}
      - {"kind": "classified", "result": {...}}
      - {"kind": "error", "exc": Exception}

    No bind_contextvars: this function is invoked from asyncio.gather in
    _process_batch; contextvars set here would bleed across the parallel
    tasks and break log correlation. document_id/run_id are passed as
    explicit kwargs to every log call instead.
    """
    async with session_factory() as session:
        async with session.begin():
            current_run_id = await get_current_run_id(session, msg.document_id)
    if current_run_id != msg.run_id:
        log.info(
            "stale message dropped",
            document_id=msg.document_id,
            run_id=str(msg.run_id),
            expected_run_id=str(current_run_id) if current_run_id else None,
        )
        return {"kind": "stale"}

    started = time.monotonic()
    try:
        result = await llm_client.classify(msg.text, msg.sentence, msg.nlp_label)
    except Exception as e:
        log.error(
            "classification error",
            document_id=msg.document_id,
            run_id=str(msg.run_id),
            error_type=type(e).__name__,
            error=str(e),
        )
        return {"kind": "error", "exc": e}

    duration_ms = int((time.monotonic() - started) * 1000)
    usd = (
        result["input_tokens"] * INPUT_USD_PER_1K / 1000
        + result["output_tokens"] * OUTPUT_USD_PER_1K / 1000
    )
    log.info(
        "classification call",
        document_id=msg.document_id,
        run_id=str(msg.run_id),
        model=llm_client.model,
        duration_ms=duration_ms,
        input_tokens=result["input_tokens"],
        output_tokens=result["output_tokens"],
        usd=usd,
    )
    return {"kind": "classified", "result": result}


async def persist_classifications(
    items: list[tuple[ClassificationRequest, dict[str, Any]]],
    session_factory: async_sessionmaker[AsyncSession],
    *,
    batch_started_at: datetime,
) -> None:
    """Phase 3 of the batched consumer: one DB transaction for the whole batch.

    - START_LLM_SQL via executemany over unique (document_id, run_id) pairs in
      the batch (predicate WHERE llm_started_at IS NULL keeps it idempotent).
      `batch_started_at` is the Python-side wall-clock captured before classify;
      passing it (vs. NOW()) keeps llm_seconds non-zero in the single-batch case
      where START_LLM_SQL and DONE_TRANSITION_SQL share one transaction.
    - UPDATE_TOKEN_SQL via executemany over per-item params (the existing
      single-row SQL — no SQL changes needed).
    - DONE_TRANSITION_SQL once per unique document_id; capture RETURNING for
      the existing done-transition log line.
    """
    if not items:
        return

    # Preserve insertion order while deduping; lets the loop below print
    # done-transition logs in document-arrival order.
    unique_doc_runs: dict[tuple[str, Any], None] = {}
    for msg, _ in items:
        unique_doc_runs[(msg.document_id, msg.run_id)] = None

    update_params = [
        {
            "c": result["classification"],
            "cf": result["confidence"],
            "r": result["reasoning"],
            "tid": msg.token_id,
            "rid": msg.run_id,
        }
        for msg, result in items
    ]

    async with session_factory() as session:
        async with session.begin():
            await session.execute(
                START_LLM_SQL,
                [
                    {"id": d, "rid": r, "started_at": batch_started_at}
                    for d, r in unique_doc_runs
                ],
            )
            await session.execute(UPDATE_TOKEN_SQL, update_params)

            for document_id, run_id in unique_doc_runs:
                done_row = (
                    await session.execute(
                        DONE_TRANSITION_SQL,
                        {"id": document_id, "rid": run_id},
                    )
                ).first()
                if done_row is not None:
                    log.info(
                        "done transition",
                        document_id=document_id,
                        total_tokens=done_row.total_tokens,
                        llm_ended_at=str(done_row.llm_ended_at),
                    )
