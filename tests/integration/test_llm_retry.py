"""End-to-end exercise of retry_openai: AsyncOpenAI.chat.completions.create
raises RateLimitError on the first call, then returns a valid structured-
outputs response. The document still reaches DONE.

Mocking at AsyncOpenAI level (instead of LlmClient.classify, which the
autouse fixture in conftest.py replaces) is what makes the retry path actually
run — see services/llm_service/openai_client.py LlmClient.classify."""
from __future__ import annotations

import asyncio
import contextlib
import json

import httpx
from openai import RateLimitError

# Captured at module import time, before any pytest fixture runs — so this is
# the unpatched LlmClient.classify, not the autouse mock's replacement.
from services.llm_service.openai_client import LlmClient as _LlmClient
_ORIGINAL_CLASSIFY = _LlmClient.classify

from tests.integration._helpers import poll_status


class _FakeMessage:
    def __init__(self, content: str): self.content = content


class _FakeChoice:
    def __init__(self, content: str): self.message = _FakeMessage(content)


class _FakeUsage:
    prompt_tokens = 10
    completion_tokens = 5


class _FakeResponse:
    def __init__(self, content: str):
        self.choices = [_FakeChoice(content)]
        self.usage = _FakeUsage()


def _make_rate_limit_error() -> RateLimitError:
    req = httpx.Request("POST", "https://api.openai.com/v1/chat/completions")
    resp = httpx.Response(429, request=req)
    return RateLimitError(message="rate limited", response=resp, body=None)


async def test_retry_recovers_from_rate_limit(
    reset_db, database_url, kafka_bootstrap, monkeypatch
):
    # Restore the real classify (the autouse mock replaced it for this test).
    from services.llm_service import openai_client
    monkeypatch.setattr(openai_client.LlmClient, "classify", _ORIGINAL_CLASSIFY)

    # Fake AsyncOpenAI: raise RateLimitError once, then return a valid response.
    create_calls = {"n": 0}
    response_content = json.dumps(
        {"classification": "PERSON", "confidence": "high", "reasoning": "test"}
    )

    async def _fake_create(**kwargs):
        create_calls["n"] += 1
        if create_calls["n"] == 1:
            raise _make_rate_limit_error()
        return _FakeResponse(response_content)

    fake_completions = type("FakeCompletions", (), {"create": staticmethod(_fake_create)})()
    fake_chat = type("FakeChat", (), {"completions": fake_completions})()

    class FakeAsyncOpenAI:
        def __init__(self, *_args, **_kwargs): pass
        chat = fake_chat

    monkeypatch.setattr(openai_client, "AsyncOpenAI", FakeAsyncOpenAI)

    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("KAFKA_BOOTSTRAP", kafka_bootstrap)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("LOG_LEVEL", "WARNING")
    monkeypatch.setenv("GROUP_INSTANCE_ID", "test-1")

    from services.api.main import app
    from services.llm_service.main import main as llm_main
    from services.nlp_service.main import main as nlp_main

    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", lambda *a, **kw: None)

    transport = httpx.ASGITransport(app=app)
    client = httpx.AsyncClient(transport=transport, base_url="http://testserver")

    async with app.router.lifespan_context(app):
        nlp_task = asyncio.create_task(nlp_main(), name="nlp-consumer")
        llm_task = asyncio.create_task(llm_main(), name="llm-consumer")
        try:
            doc_id = "t-retry"
            r = await client.post(
                "/process", json={"document_id": doc_id, "text": "John Smith was here."}
            )
            assert r.status_code == 200, r.text

            await poll_status(client, doc_id, timeout=30.0)

            assert create_calls["n"] >= 2, (
                f"expected ≥2 AsyncOpenAI.create calls (1 retry); got {create_calls['n']}"
            )
        finally:
            await client.aclose()
            for t in (nlp_task, llm_task):
                t.cancel()
            for t in (nlp_task, llm_task):
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.wait_for(t, timeout=5.0)
