from sqlalchemy import text


INSERT_TOKEN_SQL = text(
    """
    INSERT INTO tokens (
        token_id, document_id, run_id, text, nlp_label,
        start_char, end_char, sentence, created_at
    )
    VALUES (
        :token_id, :document_id, :run_id, :text, :nlp_label,
        :start_char, :end_char, :sentence, :created_at
    )
    ON CONFLICT (document_id, run_id, start_char, end_char) DO NOTHING
    """
)


SELECT_TOKENS_SQL = text(
    """
    SELECT token_id, text, nlp_label, start_char, end_char, sentence
      FROM tokens
     WHERE document_id = :document_id AND run_id = :run_id
     ORDER BY start_char
    """
)


# total_tokens IS NULL makes this idempotent on Kafka redelivery: a re-run of
# the same handle() will skip the UPDATE if total_tokens was already set by the
# previous attempt. A fresh POST /process resets total_tokens to NULL via the
# API's run-bump UPSERT, so this predicate doesn't block legitimate new runs.
FINALIZE_DOCUMENT_SQL = text(
    """
    UPDATE documents
       SET total_tokens  = :n,
           nlp_ended_at  = NOW(),
           status        = 'CLASSIFYING',
           updated_at    = NOW()
     WHERE document_id     = :document_id
       AND current_run_id  = :run_id
       AND total_tokens IS NULL
    """
)
