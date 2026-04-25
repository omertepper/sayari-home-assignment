---
sent_by: user
phase: part-4 / refactor
---

Let's move on to improve the services code quality a bit. the services are pretty good and straight forward - but there are few things we can do to improve them even more:
- move helper functions to a dedicated file, they shouldn't live in the core logic files.
- move SQL queries to a dedicated file, for example:
_STATUS_SQL = text(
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

shouldn't be in the routes file.


go over the 3 services(api,llm_service and npl_service) and apply those improvements
