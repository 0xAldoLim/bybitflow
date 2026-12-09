"""Restart failed subsystem tasks with bounded delay; cancellation remains shutdown."""

import asyncio
import random
import time

from .storage import now_ms

# A task that ran this long before failing was healthy: its failure starts the
# backoff again instead of inheriting every earlier failure in the process.
HEALTHY_RUN_SECONDS = 300


async def supervise(store, name, factory):
    failures = 0
    while True:
        previous = store.get("supervisor:" + name, {})
        store.put(
            "supervisor:" + name, previous | dict(state="RUNNING", last_attempt_ms=now_ms(), retries=failures)
        )
        started = time.monotonic()
        try:
            await factory()
            raise RuntimeError("Long-running subsystem exited unexpectedly")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if time.monotonic() - started >= HEALTHY_RUN_SECONDS:
                failures = 0
            failures += 1
            delay = min(60, 2 ** min(failures, 6)) + random.random()
            store.put(
                "supervisor:" + name,
                dict(
                    state="RECOVERING",
                    last_error_type=type(exc).__name__,
                    last_error_ms=now_ms(),
                    retries=failures,
                    retry_seconds=delay,
                ),
            )
            await asyncio.sleep(delay)
