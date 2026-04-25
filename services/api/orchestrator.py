from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.messages import ExtractionRequest
from libs.shared.outbox import enqueue
from libs.shared.resilience import retry_db
from services.api.queries import UPSERT_SQL


class ProcessRequest(BaseModel):
    document_id: str
    text: str


class ProcessResponse(BaseModel):
    document_id: str
    run_id: UUID


async def handle_process(body: ProcessRequest, session: AsyncSession) -> ProcessResponse:
    new_run_id = uuid4()
    now = datetime.now(timezone.utc)

    async def _do() -> None:
        async with session.begin():
            await session.execute(
                UPSERT_SQL,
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
