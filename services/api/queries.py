from sqlalchemy import text
from sqlalchemy.sql.elements import TextClause


STATUS_SQL = text(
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


UPSERT_SQL = text(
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


def list_tokens_count_sql(where_sql: str) -> TextClause:
    return text(f"SELECT COUNT(*) FROM tokens WHERE {where_sql}")


def list_tokens_select_sql(where_sql: str) -> TextClause:
    return text(
        f"SELECT token_id, document_id, run_id, text, nlp_label, start_char, end_char, "
        f"sentence, llm_classification, llm_confidence, llm_reasoning, classified_at, created_at "
        f"FROM tokens WHERE {where_sql} "
        f"ORDER BY start_char ASC, token_id ASC LIMIT :limit OFFSET :offset"
    )
