from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.messages import ExtractionRequest
from libs.shared.outbox import enqueue
from libs.shared.resilience import retry_db


class ProcessRequest(BaseModel):
    document_id: str
    text: str


class ProcessResponse(BaseModel):
    document_id: str
    run_id: UUID


_UPSERT_SQL = text(
    """
    INSERT INTO documents (
        document_id, current_run_id, status, total_tokens,
        nlp_started_at, nlp_ended_at, llm_started_at, llm_ended_at,
        created_at, updated_at
    )
    VALUES (
        :document_id, :run_id, 'EXTRACTING', NULL,
        :now, NULL, NULL, NULL,
        :now, :now
    )
    ON CONFLICT (document_id) DO UPDATE SET
        current_run_id = EXCLUDED.current_run_id,
        status         = 'EXTRACTING',
        total_tokens   = NULL,
        nlp_started_at = EXCLUDED.nlp_started_at,
        nlp_ended_at   = NULL,
        llm_started_at = NULL,
        llm_ended_at   = NULL,
        updated_at     = EXCLUDED.updated_at
    """
)


async def handle_process(body: ProcessRequest, session: AsyncSession) -> ProcessResponse:
    new_run_id = uuid4()
    now = datetime.now(timezone.utc)

    async def _do() -> None:
        async with session.begin():
            await session.execute(
                _UPSERT_SQL,
                {"document_id": body.document_id, "run_id": new_run_id, "now": now},
            )
            payload = ExtractionRequest(
                document_id=body.document_id,
                run_id=new_run_id,
                text=body.text,
                published_at=now,
            ).model_dump(mode="json")
            await enqueue(session, "extraction-requests", body.document_id, payload)

    async for attempt in retry_db:
        with attempt:
            await _do()

    return ProcessResponse(document_id=body.document_id, run_id=new_run_id)
