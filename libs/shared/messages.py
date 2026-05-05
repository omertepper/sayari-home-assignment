from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class ExtractionRequest(BaseModel):
    """Orchestrator -> NLP service. One per chunk.

    The body is split at the API to fit Kafka's 1MB message limit and to keep
    the event loop responsive on large requests. NLP processes chunks
    independently and reconciles via documents.processed_chunk_indices.
    """

    model_config = ConfigDict(frozen=True)

    document_id: str
    run_id: UUID
    chunk_index: int
    start_char: int
    text: str
    published_at: datetime


class ClassificationRequest(BaseModel):
    """NLP service -> LLM service. One per extracted token."""

    model_config = ConfigDict(frozen=True)

    document_id: str
    run_id: UUID
    token_id: UUID
    text: str
    nlp_label: str
    sentence: str
    start_char: int
    end_char: int
    published_at: datetime
