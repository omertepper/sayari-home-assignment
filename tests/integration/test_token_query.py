"""§4.6 token query API: filter + pagination."""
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
