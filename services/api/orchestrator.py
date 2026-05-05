import asyncio
from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from libs.shared.chunking import split_into_chunks
from libs.shared.messages import ExtractionRequest
from libs.shared.outbox import enqueue_many
from libs.shared.resilience import retry_db
from services.api.queries import upsert_document_stmt


class ProcessRequest(BaseModel):
    document_id: str
    text: str


class ProcessResponse(BaseModel):
    document_id: str
    run_id: UUID


async def handle_process(body: ProcessRequest, session: AsyncSession) -> ProcessResponse:
    new_run_id = uuid4()
    now = datetime.now(timezone.utc)

    # Chunk in memory before the DB transaction. Offloaded to a thread so
    # the UTF-8 encode pass over a 100MB body doesn't block the event loop —
    # CPython's str.encode releases the GIL for large strings, letting
    # /healthz and other in-flight requests get serviced during the encode.
    chunks = await asyncio.to_thread(split_into_chunks, body.text)
    total_chunks = len(chunks)

    async def _do() -> None:
        async with session.begin():
            await session.execute(
                upsert_document_stmt(body.document_id, new_run_id, now, total_chunks)
            )
            await enqueue_many(
                session,
                [
                    (
                        "extraction-requests",
                        body.document_id,  # partition key: chunks of one doc serialize
                        ExtractionRequest(
                            document_id=body.document_id,
                            run_id=new_run_id,
                            chunk_index=i,
                            start_char=start,
                            text=chunk_text,
                            published_at=now,
                        ).model_dump(mode="json"),
                    )
                    for i, (start, chunk_text) in enumerate(chunks)
                ],
            )

    async for attempt in retry_db:
        with attempt:
            await _do()

    return ProcessResponse(document_id=body.document_id, run_id=new_run_id)
