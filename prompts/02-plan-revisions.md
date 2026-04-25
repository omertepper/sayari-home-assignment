---
sent_by: user
phase: part-4 / plan revisions
---

regarding your questions:
1. You can implement the orchestrator and the api as the same component as they are all REST endpoints for now.
2. Ignore Prometheus + Grafana completly in your implementation. (also remove metrics.py from libs/shared)
3. implement minimal DLQ with no active consumer for now.
4. avoid Classification cache table, irrelevant for poc.
5. your test documents are good for now, we might expand them later.

more points from my end:
- use confluenct official sdk for kafka usage, DO NOT USE aiokafka. aiokafka implementation to cooperative-sticky is broken.
