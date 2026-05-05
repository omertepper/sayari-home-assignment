from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.db import Document
from libs.shared.logging import bind_contextvars
from services.api.helpers import seconds_between, to_iso
from services.api.orchestrator import ProcessRequest, ProcessResponse, handle_process
from services.api.queries import (
    classified_count_stmt,
    list_tokens_count_stmt,
    list_tokens_select_stmt,
)

router = APIRouter()


async def get_session(request: Request) -> AsyncSession:
    async with request.app.state.session_factory() as session:
        yield session


@router.post("/process", response_model=ProcessResponse)
async def process(body: ProcessRequest, session: AsyncSession = Depends(get_session)) -> ProcessResponse:
    bind_contextvars(document_id=body.document_id)
    response = await handle_process(body, session)
    bind_contextvars(run_id=str(response.run_id))
    return response


@router.get("/documents/{document_id}/status")
async def get_status(document_id: str, session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    bind_contextvars(document_id=document_id)
    doc = await session.get(Document, document_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="document not found")

    classified_count = await session.scalar(
        classified_count_stmt(doc.document_id, doc.current_run_id)
    )

    return {
        "document_id": doc.document_id,
        "status": doc.status,
        "total_tokens": doc.total_tokens,
        "classified_count": classified_count or 0,
        "durations": {
            "nlp_seconds": seconds_between(doc.nlp_started_at, doc.nlp_ended_at),
            "llm_seconds": seconds_between(doc.llm_started_at, doc.llm_ended_at),
            "total_seconds": seconds_between(doc.nlp_started_at, doc.llm_ended_at),
        },
        "timestamps": {
            "nlp_started_at": to_iso(doc.nlp_started_at),
            "nlp_ended_at": to_iso(doc.nlp_ended_at),
            "llm_started_at": to_iso(doc.llm_started_at),
            "llm_ended_at": to_iso(doc.llm_ended_at),
        },
    }


@router.get("/documents/{document_id}/tokens")
async def list_tokens(
    document_id: str,
    classification: str | None = Query(default=None),
    nlp_label: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
) -> dict[str, Any]:
    bind_contextvars(document_id=document_id)
    total = await session.scalar(
        list_tokens_count_stmt(document_id, classification, nlp_label)
    )
    tokens = (
        await session.scalars(
            list_tokens_select_stmt(document_id, classification, nlp_label, limit, offset)
        )
    ).all()

    items = [
        {
            "token_id": str(t.token_id),
            "document_id": t.document_id,
            "run_id": str(t.run_id),
            "text": t.text,
            "nlp_label": t.nlp_label,
            "start_char": t.start_char,
            "end_char": t.end_char,
            "sentence": t.sentence,
            "llm_classification": t.llm_classification,
            "llm_confidence": t.llm_confidence,
            "llm_reasoning": t.llm_reasoning,
            "classified_at": to_iso(t.classified_at),
            "created_at": to_iso(t.created_at),
        }
        for t in tokens
    ]

    return {"items": items, "total": total or 0, "limit": limit, "offset": offset}


@router.get("/healthz")
async def healthz(request: Request, response: Response) -> dict[str, str]:
    producer = getattr(request.app.state, "producer", None)
    if producer is None:
        response.status_code = 503
        return {"status": "no_producer"}
    try:
        async with request.app.state.session_factory() as session:
            await session.execute(text("SELECT 1"))
    except Exception:
        response.status_code = 503
        return {"status": "db_unavailable"}
    return {"status": "ok"}
