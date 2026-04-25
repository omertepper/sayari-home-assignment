from sqlalchemy import text


# §2.5 First-write llm_started_at via COALESCE.
START_LLM_SQL = text(
    """
    UPDATE documents
       SET llm_started_at = COALESCE(llm_started_at, NOW()),
           updated_at = NOW()
     WHERE document_id = :id
       AND current_run_id = :rid
    """
)


# §3.1 Decision 2: WHERE llm_classification IS NULL is the idempotency
# mechanism — a redelivered message updates zero rows.
UPDATE_TOKEN_SQL = text(
    """
    UPDATE tokens
       SET llm_classification = :c,
           llm_confidence = :cf,
           llm_reasoning = :r,
           classified_at = NOW()
     WHERE token_id = :tid
       AND run_id = :rid
       AND llm_classification IS NULL
    """
)


# §2.5 DONE transition (verbatim). status='CLASSIFYING' makes this at-most-once-per-run.
DONE_TRANSITION_SQL = text(
    """
    UPDATE documents d
       SET llm_ended_at = NOW(),
           status       = 'DONE',
           updated_at   = NOW()
     WHERE d.document_id    = :id
       AND d.current_run_id = :rid
       AND d.status         = 'CLASSIFYING'
       AND d.total_tokens IS NOT NULL
       AND d.total_tokens = (
             SELECT COUNT(*) FROM tokens t
              WHERE t.document_id        = d.document_id
                AND t.run_id             = d.current_run_id
                AND t.llm_classification IS NOT NULL
           )
    """
)


SELECT_TOTAL_TOKENS_SQL = text(
    "SELECT total_tokens FROM documents WHERE document_id = :id"
)
