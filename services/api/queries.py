from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from libs.shared.db import Document, Token


def upsert_document_stmt(document_id: str, run_id, now, total_chunks: int):
    """Atomic UPSERT that re-initializes the run on every POST /process.

    Kept as `pg_insert().on_conflict_do_update()` because Postgres ON CONFLICT
    is the only race-free atomic upsert under contention; the ORM
    "load-or-create" pattern (`session.get`; if None then `session.add`) opens
    a window where two concurrent POSTs both see no row and both insert.
    """
    ins = pg_insert(Document).values(
        document_id=document_id,
        current_run_id=run_id,
        status="EXTRACTING",
        total_tokens=None,
        total_chunks=total_chunks,
        processed_chunk_indices=[],
        nlp_started_at=now,
        nlp_ended_at=None,
        llm_started_at=None,
        llm_ended_at=None,
        created_at=now,
        updated_at=now,
    )
    return ins.on_conflict_do_update(
        index_elements=["document_id"],
        set_=dict(
            current_run_id=ins.excluded.current_run_id,
            status="EXTRACTING",
            total_tokens=None,
            total_chunks=ins.excluded.total_chunks,
            processed_chunk_indices=[],
            nlp_started_at=ins.excluded.nlp_started_at,
            nlp_ended_at=None,
            llm_started_at=None,
            llm_ended_at=None,
            updated_at=ins.excluded.updated_at,
        ),
    )


def classified_count_stmt(document_id: str, current_run_id):
    """Count tokens with a non-null llm_classification for the given run."""
    return (
        select(func.count())
        .select_from(Token)
        .where(
            Token.document_id == document_id,
            Token.run_id == current_run_id,
            Token.llm_classification.is_not(None),
        )
    )


def _apply_token_filters(stmt, classification: str | None, nlp_label: str | None):
    if classification is not None:
        stmt = stmt.where(Token.llm_classification == classification)
    if nlp_label is not None:
        stmt = stmt.where(Token.nlp_label == nlp_label)
    return stmt


# Scoping the result to the current run keeps pagination coherent across
# re-runs of the same document.
def _run_scope(document_id: str):
    return (
        select(Document.current_run_id)
        .where(Document.document_id == document_id)
        .scalar_subquery()
    )


def list_tokens_count_stmt(
    document_id: str,
    classification: str | None,
    nlp_label: str | None,
):
    stmt = (
        select(func.count())
        .select_from(Token)
        .where(
            Token.document_id == document_id,
            Token.run_id == _run_scope(document_id),
        )
    )
    return _apply_token_filters(stmt, classification, nlp_label)


def list_tokens_select_stmt(
    document_id: str,
    classification: str | None,
    nlp_label: str | None,
    limit: int,
    offset: int,
):
    """Returns a `select(Token)` — execute via `session.scalars(...)` to get
    `Token` instances back."""
    stmt = (
        select(Token)
        .where(
            Token.document_id == document_id,
            Token.run_id == _run_scope(document_id),
        )
        .order_by(Token.start_char.asc(), Token.token_id.asc())
        .limit(limit)
        .offset(offset)
    )
    return _apply_token_filters(stmt, classification, nlp_label)
