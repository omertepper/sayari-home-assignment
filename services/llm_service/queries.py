from sqlalchemy import bindparam, func, update

from libs.shared.db import Token


# Bulk per-token UPDATE kept as a Core expression (executed via
# session.connection()). The `WHERE llm_classification IS NULL` predicate is
# the Kafka-redelivery idempotency mechanism: a redelivered classification
# updates zero rows because Postgres evaluates the predicate atomically at
# UPDATE time, after acquiring the row lock. The ORM equivalent (load
# Token instances, check in Python, mutate, flush) opens a race window
# between the check and the UPDATE, so the bulk statement stays Core.
UPDATE_TOKEN_SQL = (
    update(Token)
    .where(
        Token.token_id == bindparam("tid"),
        Token.run_id == bindparam("rid"),
        Token.llm_classification.is_(None),
    )
    .values(
        llm_classification=bindparam("c"),
        llm_confidence=bindparam("cf"),
        llm_reasoning=bindparam("r"),
        classified_at=func.now(),
    )
    .execution_options(synchronize_session=False)
)
