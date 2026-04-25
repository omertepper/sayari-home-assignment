from typing import TypedDict

import spacy

# Loaded once at import. spaCy.Language is sync and CPU-bound — callers must
# wrap extract() in asyncio.to_thread to avoid blocking the event loop.
_nlp = spacy.load("en_core_web_sm")


class Entity(TypedDict):
    text: str
    nlp_label: str
    start_char: int
    end_char: int
    sentence: str


def extract(text: str) -> list[Entity]:
    doc = _nlp(text)
    return [
        {
            "text": ent.text,
            "nlp_label": ent.label_,
            "start_char": ent.start_char,
            "end_char": ent.end_char,
            "sentence": ent.sent.text,
        }
        for ent in doc.ents
    ]
