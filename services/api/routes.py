from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.logging import bind_contextvars
from services.api.helpers import seconds_between, to_iso
from services.api.orchestrator import ProcessRequest, ProcessResponse, handle_process
from services.api.queries import (
    STATUS_SQL,
    list_tokens_count_sql,
    list_tokens_select_sql,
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
    row = (await session.execute(STATUS_SQL, {"id": document_id})).mappings().first()
    if row is None:
        raise HTTPException(status_code=404, detail="document not found")

    return {
        "document_id": row["document_id"],
        "status": row["status"],
        "total_tokens": row["total_tokens"],
        "classified_count": row["classified_count"],
        "durations": {
            "nlp_seconds": seconds_between(row["nlp_started_at"], row["nlp_ended_at"]),
            "llm_seconds": seconds_between(row["llm_started_at"], row["llm_ended_at"]),
            "total_seconds": seconds_between(row["nlp_started_at"], row["llm_ended_at"]),
        },
        "timestamps": {
            "nlp_started_at": to_iso(row["nlp_started_at"]),
            "nlp_ended_at": to_iso(row["nlp_ended_at"]),
            "llm_started_at": to_iso(row["llm_started_at"]),
            "llm_ended_at": to_iso(row["llm_ended_at"]),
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
    where = ["document_id = :id"]
    params: dict[str, Any] = {"id": document_id}
    if classification is not None:
        where.append("llm_classification = :classification")
        params["classification"] = classification
    if nlp_label is not None:
        where.append("nlp_label = :nlp_label")
        params["nlp_label"] = nlp_label
    where_sql = " AND ".join(where)

    total = await session.scalar(list_tokens_count_sql(where_sql), params)
    rows = (
        await session.execute(
            list_tokens_select_sql(where_sql),
            {**params, "limit": limit, "offset": offset},
        )
    ).mappings().all()

    items = []
    for r in rows:
        item = dict(r)
        item["token_id"] = str(item["token_id"])
        item["run_id"] = str(item["run_id"])
        item["classified_at"] = to_iso(item["classified_at"])
        item["created_at"] = to_iso(item["created_at"])
        items.append(item)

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
