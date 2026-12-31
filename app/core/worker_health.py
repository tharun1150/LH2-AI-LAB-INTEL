"""Small local liveness heartbeat for containerized background workers."""

import asyncio
import os
import time
from pathlib import Path


def write_worker_heartbeat() -> None:
    path = os.getenv("WORKER_HEARTBEAT_FILE")
    if not path:
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.touch()


async def wait_for_worker_stop(
    stop_event: asyncio.Event,
    timeout_seconds: float,
    *,
    heartbeat_interval_seconds: float = 30.0,
) -> None:
    """Wait while refreshing heartbeat files so idle workers remain healthy."""
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while not stop_event.is_set():
        write_worker_heartbeat()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=min(heartbeat_interval_seconds, remaining),
            )
        except asyncio.TimeoutError:
            continue
