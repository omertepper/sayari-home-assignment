from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.logging import bind_contextvars
from services.api.orchestrator import ProcessRequest, ProcessResponse, handle_process

router = APIRouter()


async def get_session(request: Request) -> AsyncSession:
    async with request.app.state.session_factory() as session:
        yield session


_STATUS_SQL = text(
    """
    SELECT d.document_id, d.status, d.total_tokens,
           COUNT(t.*) FILTER (WHERE t.llm_classification IS NOT NULL) AS classified_count,
           d.nlp_started_at, d.nlp_ended_at, d.llm_started_at, d.llm_ended_at
      FROM documents d
      LEFT JOIN tokens t ON t.document_id = d.document_id AND t.run_id = d.current_run_id
     WHERE d.document_id = :id
     GROUP BY d.document_id
    """
)

def _seconds_between(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds(), 3)


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None


@router.post("/process", response_model=ProcessResponse)
async def process(body: ProcessRequest, session: AsyncSession = Depends(get_session)) -> ProcessResponse:
    bind_contextvars(document_id=body.document_id)
    response = await handle_process(body, session)
    bind_contextvars(run_id=str(response.run_id))
    return response


@router.get("/documents/{document_id}/status")
async def get_status(document_id: str, session: AsyncSession = Depends(get_session)) -> dict[str, Any]:
    bind_contextvars(document_id=document_id)
    row = (await session.execute(_STATUS_SQL, {"id": document_id})).mappings().first()
    if row is None:
        raise HTTPException(status_code=404, detail="document not found")

    nlp_seconds = _seconds_between(row["nlp_started_at"], row["nlp_ended_at"])
    llm_seconds = _seconds_between(row["llm_started_at"], row["llm_ended_at"])
    total_seconds = _seconds_between(row["nlp_started_at"], row["llm_ended_at"])

    return {
        "document_id": row["document_id"],
        "status": row["status"],
        "total_tokens": row["total_tokens"],
        "classified_count": row["classified_count"],
        "durations": {
            "nlp_seconds": nlp_seconds,
            "llm_seconds": llm_seconds,
            "total_seconds": total_seconds,
        },
        "timestamps": {
            "nlp_started_at": _iso(row["nlp_started_at"]),
            "nlp_ended_at": _iso(row["nlp_ended_at"]),
            "llm_started_at": _iso(row["llm_started_at"]),
            "llm_ended_at": _iso(row["llm_ended_at"]),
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

    total = await session.scalar(
        text(f"SELECT COUNT(*) FROM tokens WHERE {where_sql}"), params
    )
    rows = (
        await session.execute(
            text(
                f"SELECT token_id, document_id, run_id, text, nlp_label, start_char, end_char, "
                f"sentence, llm_classification, llm_confidence, llm_reasoning, classified_at, created_at "
                f"FROM tokens WHERE {where_sql} "
                f"ORDER BY start_char ASC, token_id ASC LIMIT :limit OFFSET :offset"
            ),
            {**params, "limit": limit, "offset": offset},
        )
    ).mappings().all()

    items = []
    for r in rows:
        item = dict(r)
        item["token_id"] = str(item["token_id"])
        item["run_id"] = str(item["run_id"])
        item["classified_at"] = _iso(item["classified_at"])
        item["created_at"] = _iso(item["created_at"])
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
