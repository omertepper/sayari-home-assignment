import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from libs.shared.db import Document, Token, get_current_run_id
from libs.shared.logging import get_logger
from libs.shared.messages import ClassificationRequest
from services.llm_service.openai_client import LlmClient
from services.llm_service.prompts import INPUT_USD_PER_1K, OUTPUT_USD_PER_1K
from services.llm_service.queries import UPDATE_TOKEN_SQL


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

    Document state transitions (start_llm and DONE) use the ORM unit-of-work:
    load `Document` instances under FOR UPDATE, mutate attributes, let the
    session flush on commit. The per-token UPDATE stays as a Core bulk
    statement — see comment in queries.py.
    """
    if not items:
        return

    # Preserve insertion order while deduping; lets the loop below print
    # done-transition logs in document-arrival order.
    unique_doc_runs: dict[tuple[str, UUID], None] = {}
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
            docs_by_id: dict[str, Document] = {
                d.document_id: d
                for d in (
                    await session.scalars(
                        select(Document)
                        .where(
                            Document.document_id.in_(
                                [d for d, _ in unique_doc_runs]
                            )
                        )
                        .with_for_update()
                    )
                ).all()
            }

            now = datetime.now(timezone.utc)

            # Stamp llm_started_at on each fresh doc via attribute mutation.
            # `batch_started_at` is the Python wall-clock captured before
            # classify; using it (vs. session-flush time) keeps llm_seconds
            # accurate when start and DONE share one transaction.
            for document_id, run_id in unique_doc_runs:
                doc = docs_by_id.get(document_id)
                if doc is None or doc.current_run_id != run_id:
                    continue
                if doc.llm_started_at is None:
                    doc.llm_started_at = batch_started_at
                    doc.updated_at = now

            # Bulk per-token UPDATE via the connection (shares the session's
            # transaction). See queries.py for why this stays Core.
            conn = await session.connection()
            await conn.execute(UPDATE_TOKEN_SQL, update_params)

            # DONE transition per document. One grouped COUNT for all docs in
            # the batch — runs in the same tx and sees the bulk-UPDATE's
            # effects (READ COMMITTED self-visibility). Holding FOR UPDATE on
            # the doc rows makes the status/total_tokens predicates safe in
            # Python.
            doc_run_pairs = [
                (d.document_id, d.current_run_id) for d in docs_by_id.values()
            ]
            classified_by_doc: dict[str, int] = dict(
                (
                    await session.execute(
                        select(Token.document_id, func.count())
                        .where(
                            tuple_(Token.document_id, Token.run_id).in_(
                                doc_run_pairs
                            ),
                            Token.llm_classification.is_not(None),
                        )
                        .group_by(Token.document_id)
                    )
                ).all()
            )
            for document_id, run_id in unique_doc_runs:
                doc = docs_by_id.get(document_id)
                if doc is None or doc.current_run_id != run_id:
                    continue
                if doc.status != "CLASSIFYING" or doc.total_tokens is None:
                    continue
                if classified_by_doc.get(doc.document_id, 0) != doc.total_tokens:
                    continue

                doc.status = "DONE"
                doc.llm_ended_at = now
                doc.updated_at = now
                log.info(
                    "done transition",
                    document_id=doc.document_id,
                    total_tokens=doc.total_tokens,
                    llm_ended_at=str(doc.llm_ended_at),
                )
