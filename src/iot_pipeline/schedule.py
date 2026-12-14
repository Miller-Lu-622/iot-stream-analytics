"""Which minutes the batch job should process next (plain Python, unit tested).

A minute is ready once it is ``lag_ms`` old at its end: by then the stream job
has flushed its Parquet files to HDFS (every 30 s) and late readings (up to
~15 s) have arrived. Minutes are processed in order and at most
``max_minutes`` per run, so a job that was down catches up in bounded steps.
"""
from __future__ import annotations

MINUTE_MS = 60_000


def floor_minute(ms: int) -> int:
    return ms // MINUTE_MS * MINUTE_MS


def latest_ready_minute(now_ms: int, lag_ms: int) -> int:
    """Start of the newest minute whose end is at least ``lag_ms`` in the past."""
    return floor_minute(now_ms - lag_ms) - MINUTE_MS


def minutes_to_process(
    last_done_ms: int | None,
    now_ms: int,
    *,
    lag_ms: int = 120_000,
    max_minutes: int = 60,
    earliest_ms: int | None = None,
) -> list[int]:
    """Minute starts (ms) to process now, oldest first.

    ``last_done_ms`` is the last minute already processed (None on first run);
    ``earliest_ms`` is the oldest reading available, used on the first run.
    """
    ready = latest_ready_minute(now_ms, lag_ms)
    if last_done_ms is not None:
        start = last_done_ms + MINUTE_MS
    elif earliest_ms is not None:
        start = floor_minute(earliest_ms)
    else:
        start = ready
    if start > ready:
        return []
    first = max(start, ready - (max_minutes - 1) * MINUTE_MS) if last_done_ms is None else start
    last = min(ready, first + (max_minutes - 1) * MINUTE_MS)
    return list(range(first, last + 1, MINUTE_MS))
