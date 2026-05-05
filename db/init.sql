CREATE TABLE documents (
    document_id              TEXT PRIMARY KEY,
    current_run_id           UUID NOT NULL,
    status                   TEXT NOT NULL
                             CHECK (status IN ('PENDING', 'EXTRACTING', 'CLASSIFYING', 'DONE', 'FAILED')),
    total_tokens             INTEGER,
    -- Chunking: API splits the body into N chunks, sends one Kafka message per
    -- chunk. processed_chunk_indices is the per-chunk idempotency set: NLP
    -- skips a redelivery if msg.chunk_index is already in the array, and
    -- finalizes the NLP phase when its length reaches total_chunks. Both are
    -- reset on every run-bump UPSERT.
    total_chunks             INTEGER NOT NULL DEFAULT 0,
    processed_chunk_indices  INTEGER[] NOT NULL DEFAULT '{}',
    nlp_started_at           TIMESTAMPTZ,
    nlp_ended_at             TIMESTAMPTZ,
    llm_started_at           TIMESTAMPTZ,
    llm_ended_at             TIMESTAMPTZ,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE tokens (
    token_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id         TEXT NOT NULL REFERENCES documents(document_id) ON DELETE CASCADE,
    run_id              UUID NOT NULL,
    text                TEXT NOT NULL,
    nlp_label           TEXT NOT NULL,
    start_char          INTEGER NOT NULL,
    end_char            INTEGER NOT NULL,
    sentence            TEXT,
    llm_classification  TEXT,
    llm_confidence      TEXT,
    llm_reasoning       TEXT,
    classified_at       TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (document_id, run_id, start_char, end_char)
);

CREATE INDEX idx_tokens_doc_run_class      ON tokens(document_id, run_id, llm_classification);
CREATE INDEX idx_tokens_doc_classification ON tokens(document_id, llm_classification);
CREATE INDEX idx_tokens_doc_nlp_label      ON tokens(document_id, nlp_label);

CREATE TABLE outbox_events (
    event_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic         TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    claimed_at    TIMESTAMPTZ,
    published_at  TIMESTAMPTZ
);

-- claimed_at NULLS FIRST orders unclaimed rows ahead of claimed ones; the
-- relay's SELECT scans them in that order with FOR UPDATE SKIP LOCKED, then
-- falls through to claimed rows (only picked up if claimed_at < stale cutoff).
CREATE INDEX idx_outbox_unpublished
    ON outbox_events (claimed_at NULLS FIRST, created_at)
    WHERE published_at IS NULL;
