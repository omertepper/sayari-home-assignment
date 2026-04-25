"""§4.6 NLP-vs-LLM disagreement: when the LLM classifies an entity differently
from spaCy's nlp_label, the disagreement is preserved in the DB and visible
through the API."""
from __future__ import annotations

from tests.integration._helpers import poll_status


async def test_disagreement_preserved_and_returned(services, monkeypatch):
    # Override the autouse classify mock with a deliberate inversion: every
    # PERSON entity gets classified as COMPANY. The autouse mock has already
    # set classify on the class; this setattr stacks on top and wins for the
    # rest of the test.
    from services.llm_service import openai_client

    async def _disagree_classify(self, entity_text, sentence, nlp_label):
        if nlp_label == "PERSON":
            classification = "COMPANY"
        elif nlp_label == "ORG":
            classification = "PERSON"
        else:
            classification = "OTHER"
        return {
            "classification": classification,
            "confidence": "high",
            "reasoning": "test inversion",
            "input_tokens": 10,
            "output_tokens": 5,
        }

    monkeypatch.setattr(openai_client.LlmClient, "classify", _disagree_classify)

    doc_id = "t-disagree"
    text = "John Smith and Mary Johnson met Acme Corp executives in Boston."
    r = await services.post("/process", json={"document_id": doc_id, "text": text})
    assert r.status_code == 200, r.text

    await poll_status(services, doc_id, timeout=30.0)

    items = (await services.get(f"/documents/{doc_id}/tokens")).json()["items"]
    person_to_company = [
        t for t in items
        if t["nlp_label"] == "PERSON" and t["llm_classification"] == "COMPANY"
    ]
    assert person_to_company, (
        "expected at least one PERSON->COMPANY disagreement; got: "
        f"{[(t['text'], t['nlp_label'], t['llm_classification']) for t in items]}"
    )
