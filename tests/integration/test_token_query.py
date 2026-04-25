"""§4.6 token query API: filter + pagination + per-run scoping."""
from tests.integration._helpers import poll_status


async def test_token_filter_and_pagination(services):
    doc_id = "t-query"
    # Two PERSONs, two ORGs, one GPE, one DATE — gives us enough variety to
    # exercise classification filtering and pagination.
    text = (
        "Sarah Connor met with John Smith at Cyberdyne Systems in Los Angeles. "
        "They returned to Acme Corp in New York on December 1, 2026."
    )

    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200

    status = await poll_status(services, doc_id, timeout=30.0)
    assert status["status"] == "DONE"

    # The mock maps spaCy PERSON -> PERSON.
    persons = (await services.get(
        f"/documents/{doc_id}/tokens",
        params={"classification": "PERSON", "limit": 500},
    )).json()
    assert persons["total"] >= 2
    for item in persons["items"]:
        assert item["llm_classification"] == "PERSON"

    # Pagination: limit=1 with offset=0 vs offset=1 must return different rows.
    a = (await services.get(
        f"/documents/{doc_id}/tokens",
        params={"classification": "PERSON", "limit": 1, "offset": 0},
    )).json()
    b = (await services.get(
        f"/documents/{doc_id}/tokens",
        params={"classification": "PERSON", "limit": 1, "offset": 1},
    )).json()
    assert len(a["items"]) == 1 and len(b["items"]) == 1
    assert a["items"][0]["token_id"] != b["items"][0]["token_id"]


async def test_token_query_scoped_to_current_run(services):
    """GET /tokens returns only the current run's tokens; previous runs'
    tokens never leak into the result, regardless of the historical state
    of the tokens table."""
    doc_id = "t-query-multi-run"
    text = "John Smith works at Acme Corp."

    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200
    run_1 = r.json()["run_id"]
    await poll_status(services, doc_id, timeout=30.0)

    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200
    run_2 = r.json()["run_id"]
    assert run_2 != run_1
    s2 = await poll_status(services, doc_id, timeout=30.0)
    run_2_count = s2["total_tokens"]
    assert run_2_count > 0

    result = (await services.get(
        f"/documents/{doc_id}/tokens", params={"limit": 500}
    )).json()
    assert result["total"] == run_2_count, (
        f"expected count to match run_2 total ({run_2_count}); got {result['total']}"
    )
    for item in result["items"]:
        assert item["run_id"] == run_2
