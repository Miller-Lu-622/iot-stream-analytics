"""Checks on the pipeline itself, and site-level roll-up of device alerts.

Device alerts say a sensor looks wrong. These checks say the *pipeline* (or a
whole site) looks wrong, which needs a different person and a different fix:

* ``query_restarted`` (raised by the stream job itself): a query failed and was restarted from its checkpoint.
* ``query_lagging``: a streaming query's batch takes longer than its trigger
  interval (batch time / trigger interval > 1), so it cannot keep up and lag will grow.
* ``clock_offset``: a device's readings reach Kafka much later (or earlier) than
  their own timestamp says, on median, so its clock is off. Event-time windows
  then drop or misplace its data.
* ``late_data``: the share of readings arriving more than 2 s after their
  event time is unusually high (network or gateway trouble).
* ``low_completeness``: the batch layer received far fewer readings for a site
  and minute than its devices should have sent.
* ``site_outage``: many devices at one site went offline together. One site
  alert replaces a flood of per-device ``offline`` alerts.
* ``worker_down``: the Spark cluster has fewer live workers than it had
  recently, so executors (and their cores) were lost.
* ``task_failures``: Spark tasks failed since the last look (an executor
  died, or a task hit an error and is being retried).

Every check fires only after it has been bad a few times in a row and resolves
only after it has been good as many times, and only those changes are reported,
so a flapping metric doesn't flood the alert log. The classes are plain Python
so they are unit tested without Spark.
"""
from __future__ import annotations

import math
import re
import threading
from collections import deque
from collections.abc import Hashable, Iterable
from dataclasses import dataclass, field


@dataclass(frozen=True)
class CheckRules:
    max_trigger_load: float = 1.0
    slow_batches: int = 3  # consecutive batches over the limit before firing
    max_clock_offset_ms: float = 5_000.0  # per-device median of (Kafka time - event time)
    late_after_ms: int = 2_000
    max_late_share: float = 0.05
    min_completeness: float = 0.8
    checks_to_change: int = 2  # for clock offset and late data
    site_window_ms: int = 60_000
    site_min_devices: int = 5
    site_min_share: float = 0.3  # of the devices known on the site
    site_recovered_share: float = 0.8
    site_known_window_ms: int = 600_000  # a site's size = most devices seen at once in this window
    workers_window_ms: int = 600_000  # expected workers = most seen alive in this window


@dataclass(frozen=True)
class OpsAlert:
    check: str
    subject: str  # query name, device id or site
    state: str  # "firing" or "resolved"
    value: float
    threshold: float
    ts_ms: int
    message: str = ""


def parse_interval(text: str) -> int:
    """'5 seconds' / '1 minute' / '500 milliseconds' -> milliseconds."""
    m = re.fullmatch(r"\s*([\d.]+)\s*(millisecond|second|minute|hour)s?\s*", text)
    if not m:
        raise ValueError(f"cannot parse interval {text!r}")
    unit = {"millisecond": 1, "second": 1_000, "minute": 60_000, "hour": 3_600_000}[m.group(2)]
    return int(float(m.group(1)) * unit)


class Debouncer:
    """Per-key on/off state that changes only after ``to_fire`` bad or
    ``to_resolve`` good observations in a row. ``update`` returns "firing" or
    "resolved" on a change, otherwise None."""

    def __init__(self, to_fire: int, to_resolve: int | None = None):
        self.to_fire = to_fire
        self.to_resolve = to_resolve or to_fire
        self.firing: set[Hashable] = set()
        self._run: dict[Hashable, int] = {}

    def update(self, key: Hashable, bad: bool) -> str | None:
        is_firing = key in self.firing
        if bad == is_firing:  # agrees with the current state
            self._run.pop(key, None)
            return None
        run = self._run.get(key, 0) + 1
        if run < (self.to_fire if bad else self.to_resolve):
            self._run[key] = run
            return None
        self._run.pop(key, None)
        if bad:
            self.firing.add(key)
            return "firing"
        self.firing.discard(key)
        return "resolved"

    def keys(self) -> set[Hashable]:
        return self.firing | set(self._run)


class StreamChecks:
    """Checks fed from the streaming job: trigger load, clock offset, late data."""

    def __init__(self, rules: CheckRules, trigger_ms: dict[str, int]):
        self.rules = rules
        self.trigger_ms = trigger_ms
        self._load = Debouncer(rules.slow_batches)
        self._offset = Debouncer(rules.checks_to_change)
        self._late = Debouncer(rules.checks_to_change)
        self._lock = threading.Lock()  # Spark calls the listener and foreachBatch on different threads

    def batch(self, query: str, batch_ms: float, ts_ms: int) -> tuple[float | None, list[OpsAlert]]:
        """Trigger load of one query's micro-batch, and any change in its alert."""
        trigger = self.trigger_ms.get(query)
        if not trigger:
            return None, []
        ratio = batch_ms / trigger
        limit = self.rules.max_trigger_load
        with self._lock:
            change = self._load.update(query, ratio > limit)
        if not change:
            return ratio, []
        msg = (f"{query} batches take {batch_ms / 1000:.1f}s against a {trigger / 1000:.0f}s trigger"
               if change == "firing" else f"{query} keeps up again")
        return ratio, [OpsAlert("query_lagging", query, change, ratio, limit, ts_ms, msg)]

    def ingest(self, late_share: float, device_offsets: dict[str, float], ts_ms: int) -> list[OpsAlert]:
        """``device_offsets``: median (Kafka time - event time) for the devices
        outside the allowed offset in this batch; devices not listed are fine."""
        r = self.rules
        out = []
        with self._lock:
            change = self._late.update("fleet", late_share > r.max_late_share)
            if change:
                out.append(OpsAlert("late_data", "fleet", change, late_share, r.max_late_share, ts_ms,
                                    f"{late_share:.1%} of readings arrived more than "
                                    f"{r.late_after_ms / 1000:.0f}s late"))
            for device in sorted(set(device_offsets) | self._offset.keys()):
                offset = device_offsets.get(device)
                change = self._offset.update(device, offset is not None)
                if change == "firing":
                    ahead_behind = "behind" if offset > 0 else "ahead"
                    out.append(OpsAlert("clock_offset", device, change, offset, r.max_clock_offset_ms, ts_ms,
                                        f"{device} clock about {abs(offset) / 1000:.0f}s {ahead_behind}"))
                elif change == "resolved":
                    out.append(OpsAlert("clock_offset", device, change, 0.0, r.max_clock_offset_ms, ts_ms,
                                        f"{device} clock back in line"))
        return out


class CompletenessCheck:
    """Fed by the batch job, one verdict per site and minute."""

    def __init__(self, rules: CheckRules):
        self.rules = rules
        self._state = Debouncer(1)

    def minutes(self, rows: Iterable[tuple[str, int, float]]) -> list[OpsAlert]:
        """rows: (site, minute_ms, completeness), any order."""
        out = []
        limit = self.rules.min_completeness
        for site, minute_ms, completeness in sorted(rows, key=lambda r: (r[1], r[0])):
            change = self._state.update(site, completeness < limit)
            if change:
                msg = (f"{site} sent {completeness:.0%} of expected readings"
                       if change == "firing" else f"{site} complete again")
                out.append(OpsAlert("low_completeness", site, change, completeness, limit, minute_ms, msg))
        return out


@dataclass
class _Site:
    known: int = 0
    seen: deque = field(default_factory=deque)  # (processing ms, devices seen in that batch)
    offline: deque = field(default_factory=deque)  # (processing ms, device_id)
    open_since: int | None = None


class SiteRollup:
    """Turns many ``offline`` alerts from one site into one ``site_outage``.

    Fires when, within ``site_window_ms``, at least ``site_min_devices`` and at
    least ``site_min_share`` of the site's known devices went offline. Resolves
    when the pipeline sees ``site_recovered_share`` of them again. A site's
    size is the most devices seen at once over the last ``site_known_window_ms``,
    so devices that are removed for good stop counting after a while (and an
    outage longer than that window resolves as the new normal). While the
    outage is open, further per-device ``offline`` alerts from that site are
    marked folded, so downstream consumers get one alert, not 25.
    """

    def __init__(self, rules: CheckRules):
        self.rules = rules
        self.sites: dict[str, _Site] = {}
        self._lock = threading.Lock()

    def _site(self, name: str) -> _Site:
        return self.sites.setdefault(name, _Site())

    def devices_seen(self, counts: dict[str, int], now_ms: int) -> list[OpsAlert]:
        """Devices heard from per site in the latest batch (from the pipeline query)."""
        out = []
        with self._lock:
            for name, n in counts.items():
                s = self._site(name)
                s.seen.append((now_ms, n))
                while s.seen and s.seen[0][0] < now_ms - self.rules.site_known_window_ms:
                    s.seen.popleft()
                s.known = max(c for _, c in s.seen)
                if s.open_since is not None and n >= self.rules.site_recovered_share * s.known:
                    out.append(OpsAlert("site_outage", name, "resolved", float(n), float(s.known), now_ms,
                                        f"{name}: {n} of {s.known} devices reporting again"))
                    s.open_since = None
                    s.offline.clear()
        return out

    def offline(self, alerts: Iterable[tuple[str, str, int]], now_ms: int) -> tuple[list[OpsAlert], set[str]]:
        """alerts: (site, device_id, event_ms) of this batch's offline alerts.
        Returns the site alerts that fired and the device ids to fold."""
        r = self.rules
        fired, folded = [], set()
        by_site: dict[str, list[tuple[str, int]]] = {}
        for site, device, event_ms in alerts:
            by_site.setdefault(site, []).append((device, event_ms))
        with self._lock:
            for name, items in by_site.items():
                s = self._site(name)
                if s.open_since is not None:
                    folded.update(d for d, _ in items)
                    continue
                s.offline.extend((now_ms, d) for d, _ in items)
                while s.offline and s.offline[0][0] < now_ms - r.site_window_ms:
                    s.offline.popleft()
                devices = {d for _, d in s.offline}
                need = max(r.site_min_devices, math.ceil(r.site_min_share * s.known))
                if len(devices) >= need:
                    s.open_since = now_ms
                    event_ms = max(e for _, e in items)
                    fired.append(OpsAlert("site_outage", name, "firing", float(len(devices)), float(need),
                                          event_ms, f"{name}: {len(devices)} of {s.known} devices offline"))
                    folded.update(d for d, _ in items)
        return fired, folded


class ClusterChecks:
    """Fed by ``spark_metrics.MetricsPoller`` every 30 s or so."""

    def __init__(self, rules: CheckRules):
        self.rules = rules
        self._workers = Debouncer(1, 2)
        self._failures = Debouncer(1, 2)
        self._alive_seen: deque = deque()  # (ms, alive)

    def workers(self, alive: int, ts_ms: int) -> list[OpsAlert]:
        self._alive_seen.append((ts_ms, alive))
        while self._alive_seen and self._alive_seen[0][0] < ts_ms - self.rules.workers_window_ms:
            self._alive_seen.popleft()
        expected = max(a for _, a in self._alive_seen)
        change = self._workers.update("cluster", alive < expected)
        if not change:
            return []
        msg = (f"{alive} of {expected} Spark workers alive" if change == "firing"
               else f"all {alive} Spark workers alive again")
        return [OpsAlert("worker_down", "cluster", change, float(alive), float(expected), ts_ms, msg)]

    def task_failures(self, failed_since_last: int, ts_ms: int) -> list[OpsAlert]:
        change = self._failures.update("cluster", failed_since_last > 0)
        if not change:
            return []
        msg = (f"{failed_since_last} Spark task(s) failed" if change == "firing"
               else "no failed Spark tasks lately")
        return [OpsAlert("task_failures", "cluster", change, float(failed_since_last), 0.0, ts_ms, msg)]
