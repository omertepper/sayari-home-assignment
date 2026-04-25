from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class ExtractionRequest(BaseModel):
    """Orchestrator -> NLP service."""

    model_config = ConfigDict(frozen=True)

    document_id: str
    run_id: UUID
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
