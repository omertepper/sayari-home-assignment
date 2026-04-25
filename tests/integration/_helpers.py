"""Helpers shared across the integration test files.

Lives outside conftest.py so importing from it doesn't risk re-running fixture
registration.
"""
from __future__ import annotations

import asyncio
import time

import httpx


def asyncpg_url(database_url: str) -> str:
    """SQLAlchemy URL -> raw asyncpg-compatible URL."""
    return database_url.replace("postgresql+asyncpg://", "postgresql://")


async def poll_status(
    client: httpx.AsyncClient,
    doc_id: str,
    *,
    timeout: float = 30.0,
    until: str = "DONE",
) -> dict:
    """Poll GET /documents/{id}/status until status == until or timeout."""
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        r = await client.get(f"/documents/{doc_id}/status")
        if r.status_code == 200:
            last = r.json()
            if last.get("status") == until:
                return last
        await asyncio.sleep(0.2)
    raise AssertionError(f"document {doc_id} did not reach {until} in {timeout}s; last={last}")
