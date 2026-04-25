import json

from openai import AsyncOpenAI

from libs.shared.resilience import CircuitBreaker, retry_openai

from services.llm_service.prompts import (
    CLASSIFICATION_SCHEMA,
    SYSTEM_PROMPT,
    build_user_message,
)


class LlmClient:
    def __init__(self, api_key: str, model: str, breaker: CircuitBreaker):
        # 30s per-request timeout per §3.2 "Other scenarios."
        self._client = AsyncOpenAI(api_key=api_key, timeout=30.0)
        self.model = model
        self._breaker = breaker

    async def classify(
        self, entity_text: str, sentence: str, nlp_label: str
    ) -> dict:
        """Returns {"classification","confidence","reasoning","input_tokens","output_tokens"}."""

        async def _call():
            resp = await self._client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {
                        "role": "user",
                        "content": build_user_message(entity_text, sentence, nlp_label),
                    },
                ],
                response_format={
                    "type": "json_schema",
                    "json_schema": CLASSIFICATION_SCHEMA,
                },
                temperature=0,
            )
            content = resp.choices[0].message.content
            data = json.loads(content)
            return {
                **data,
                "input_tokens": resp.usage.prompt_tokens,
                "output_tokens": resp.usage.completion_tokens,
            }

        # Retry handles transient OpenAI errors (rate limits, timeouts, 5xx);
        # the breaker trips when retries are exhausted repeatedly.
        async for attempt in retry_openai:
            with attempt:
                return await self._breaker.call(_call)
