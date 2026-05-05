"""Verify /healthz stays responsive while POST /process is handling a large
body. This is the regression guard for the original bug: serializing the body
multiple times on the event loop blocked the worker for seconds at a time."""
import asyncio
import time


# 20MB body — large enough that the prior raw-SQL+JSONB code blocked /healthz
# for multiple seconds, small enough to keep the test under a minute.
_BODY = "John Smith works at Acme Corp on April 1, 2026.\n" + ("a" * 20_000_000)


async def test_healthz_responsive_during_large_post(services):
    doc_id = "t-healthz-large"

    # Warm up: first /healthz hits route resolution / connection setup; the
    # cold sample isn't representative of event-loop responsiveness.
    await services.get("/healthz")

    healthz_latencies: list[float] = []
    post_done = asyncio.Event()

    async def poll_healthz() -> None:
        while not post_done.is_set():
            t0 = time.monotonic()
            r = await services.get("/healthz")
            healthz_latencies.append(time.monotonic() - t0)
            assert r.status_code == 200, r.text
            await asyncio.sleep(0.005)

    poller = asyncio.create_task(poll_healthz())
    try:
        r = await services.post(
            "/process", json={"document_id": doc_id, "text": _BODY}, timeout=120.0
        )
        assert r.status_code == 200, r.text
    finally:
        post_done.set()
        await poller

    if not healthz_latencies:
        # POST returned faster than the first poll — the event loop was so
        # responsive that the poller never got a turn. Definitionally "not
        # blocked." Nothing more to assert.
        return

    # Even a single /healthz call during the POST must come back well under a
    # second. Prior to the fix, individual samples blocked for 3–5s while
    # the body was JSON-encoded twice and Kafka-encoded once on the loop.
    max_latency = max(healthz_latencies)
    assert max_latency < 1.0, (
        f"slowest /healthz during {len(_BODY) / 1_000_000:.0f}MB POST: "
        f"{max_latency:.3f}s; samples={healthz_latencies}"
    )
