from sqlalchemy.dialects.postgresql import insert as pg_insert

from libs.shared.db import Token


# ON CONFLICT DO NOTHING is the Kafka-redelivery idempotency mechanism: a
# redelivered NLP message finds the same (document_id, run_id, start_char,
# end_char) rows already present and skips them. Postgres-specific construct;
# the ORM unit-of-work pattern (session.add_all + flush) raises IntegrityError
# on duplicate keys, so this stays as Core.
INSERT_TOKEN_SQL = pg_insert(Token).on_conflict_do_nothing(
    index_elements=["document_id", "run_id", "start_char", "end_char"]
)
