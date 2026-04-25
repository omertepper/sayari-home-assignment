PROMPT_VERSION = "v1"

# Rates from OpenAI pricing page; update if model changes.
INPUT_USD_PER_1K = 0.00015
OUTPUT_USD_PER_1K = 0.0006

SYSTEM_PROMPT = (
    "You are an entity classifier. Given an entity and its surrounding context, "
    "classify it into exactly one of: COMPANY, PERSON, ADDRESS, DATE, OTHER. "
    "Respond with JSON matching the provided schema."
)

CLASSIFICATION_SCHEMA = {
    "name": "EntityClassification",
    "strict": True,
    "schema": {
        "type": "object",
        "additionalProperties": False,
        "required": ["classification", "confidence", "reasoning"],
        "properties": {
            "classification": {
                "type": "string",
                "enum": ["COMPANY", "PERSON", "ADDRESS", "DATE", "OTHER"],
            },
            "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
            "reasoning": {"type": "string"},
        },
    },
}


def build_user_message(entity_text: str, sentence: str, nlp_label: str) -> str:
    return (
        f'Entity: "{entity_text}"\n'
        f'Context: "{sentence}"\n'
        f'NLP label hint (may be wrong): {nlp_label}'
    )
