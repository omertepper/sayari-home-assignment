from datetime import datetime
from uuid import UUID

import orjson
from sqlalchemy import ARRAY, ForeignKey, Integer, Text, UniqueConstraint, select
from sqlalchemy.dialects.postgresql import JSONB, TIMESTAMP, UUID as PG_UUID
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class Document(Base):
    __tablename__ = "documents"

    document_id: Mapped[str] = mapped_column(Text, primary_key=True)
    current_run_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    total_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # Per-chunk progress: total_chunks set by the API on UPSERT;
    # processed_chunk_indices appended by NLP. NLP→CLASSIFYING transition
    # fires when len(processed_chunk_indices) == total_chunks.
    total_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    processed_chunk_indices: Mapped[list[int]] = mapped_column(
        ARRAY(Integer), nullable=False, default=list
    )
    nlp_started_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    nlp_ended_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    llm_started_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    llm_ended_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False)

    # All tokens for this document across runs. Callers that want only the
    # current-run tokens filter by run_id == current_run_id.
    tokens: Mapped[list["Token"]] = relationship(
        back_populates="document",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class Token(Base):
    __tablename__ = "tokens"
    __table_args__ = (
        UniqueConstraint("document_id", "run_id", "start_char", "end_char"),
    )

    token_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True)
    document_id: Mapped[str] = mapped_column(
        Text, ForeignKey("documents.document_id", ondelete="CASCADE"), nullable=False
    )
    run_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    nlp_label: Mapped[str] = mapped_column(Text, nullable=False)
    start_char: Mapped[int] = mapped_column(Integer, nullable=False)
    end_char: Mapped[int] = mapped_column(Integer, nullable=False)
    sentence: Mapped[str | None] = mapped_column(Text, nullable=True)
    llm_classification: Mapped[str | None] = mapped_column(Text, nullable=True)
    llm_confidence: Mapped[str | None] = mapped_column(Text, nullable=True)
    llm_reasoning: Mapped[str | None] = mapped_column(Text, nullable=True)
    classified_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False)

    document: Mapped["Document"] = relationship(back_populates="tokens")


class OutboxEvent(Base):
    __tablename__ = "outbox_events"

    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True)
    topic: Mapped[str] = mapped_column(Text, nullable=False)
    partition_key: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), nullable=False)
    claimed_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    published_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)


def _orjson_dumps(value) -> str:
    # SQLAlchemy's JSON/JSONB types expect the serializer to return a str.
    # orjson.dumps returns bytes (it's C-implemented and ~10× faster than
    # stdlib json.dumps); the .decode() round-trip is cheap relative to the
    # encode itself.
    return orjson.dumps(value).decode("utf-8")


def make_engine(database_url: str) -> AsyncEngine:
    # orjson for JSONB encode/decode keeps the event loop responsive when
    # writing large outbox payloads — stdlib json.dumps holds the GIL and
    # blocks for hundreds of ms on multi-MB payloads.
    return create_async_engine(
        database_url,
        json_serializer=_orjson_dumps,
        json_deserializer=orjson.loads,
    )


def make_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def get_current_run_id(session: AsyncSession, document_id: str) -> UUID | None:
    return await session.scalar(
        select(Document.current_run_id).where(Document.document_id == document_id)
    )
