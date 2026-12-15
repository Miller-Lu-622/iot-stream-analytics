"""Per-device streaming anomaly detection.

Each metric keeps two exponentially weighted averages and a noise estimate:

* ``fast`` (alpha 0.1) follows the signal closely. The noise estimate ``var``
  is the EWMA (alpha 0.02) of the squared one-step residual ``value - fast``,
  which leaves out slow trends such as the daily cycle or a drift.
* A reading whose residual is ``threshold`` noise standard deviations or more
  is a ``zscore`` alert (a spike). A run of outliers raises one alert; if it
  lasts ``shift_after`` readings it is a change of level rather than a spike,
  so ``fast`` re-syncs to it and the drift check below takes over.
* ``slow`` (alpha 0.002) lags far behind. A drift is too gradual to show up as
  a spike, but it pulls ``fast`` away from ``slow``; when the gap reaches
  ``drift_threshold`` standard deviations a ``drift`` alert is raised, once
  per episode, and ``slow`` is frozen until the signal comes back. A jump straight back to the slow
  level ends the drift without an alert.
* A metric that repeats the same value ``stuck_after`` times in a row raises
  a ``stuck`` alert (a frozen sensor).

Flagged or repeated values do not update anything, so faults don't teach the
detector that they are normal. A shift that lasts ``relearn_after`` readings is
accepted as the new normal. That also covers a detector that started while a
fault was in progress and learnt the faulty level.

The detector is plain Python so it can be unit tested without Spark; the Spark
job keeps one per device in streaming state (see ``stateful.py``).
"""
from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, field

from iot_pipeline import METRICS

DEFAULT_MIN_STD = {"temperature": 0.05, "humidity": 0.2, "vibration": 0.02, "power": 0.03}


@dataclass(frozen=True)
class DetectorParams:
    threshold: float = 5.0
    drift_threshold: float = 4.0
    fast_alpha: float = 0.1
    slow_alpha: float = 0.002
    var_alpha: float = 0.02
    warmup: int = 100
    shift_after: int = 10
    stuck_after: int = 25
    relearn_after: int = 600
    resync_gap_ms: int = 30_000  # a silence longer than this re-levels the baselines
    min_std: dict = field(default_factory=lambda: dict(DEFAULT_MIN_STD))
    # Per-metric overrides, e.g. learnt for a device type from history (tuning.py).
    metric_threshold: dict = field(default_factory=dict)
    metric_stuck_after: dict = field(default_factory=dict)

    def threshold_for(self, metric: str) -> float:
        return self.metric_threshold.get(metric, self.threshold)

    def stuck_after_for(self, metric: str) -> int:
        return self.metric_stuck_after.get(metric, self.stuck_after)


@dataclass
class MetricStats:
    fast: float = 0.0
    slow: float = 0.0
    var: float = 0.0
    n: int = 0
    last: float | None = None
    repeats: int = 0
    flagged_run: int = 0
    drifting: bool = False
    drift_run: int = 0
    resync: bool = False  # take the next value as the level (after a gap in the data)


@dataclass(frozen=True)
class Detection:
    metric: str
    value: float
    kind: str
    score: float


def _ewma(current: float, value: float, alpha: float) -> float:
    return current + alpha * (value - current)


class DeviceDetector:
    def __init__(self, params: DetectorParams = DetectorParams()):
        self.params = params
        self.stats: dict[str, MetricStats] = {}
        self.last_seen_ms: int | None = None
        self.site = ""
        self.device_type = ""
        self.source = "kafka"  # or "file": readings delivered by a site gateway's files
        self.offline = False
        self.last_z: float | None = None  # z of the last value observed, if it got one (not saved in state)

    def after_gap(self) -> None:
        """The device was silent for a while: the signal has moved on (daily
        cycle, a site that was down), so the next value becomes the level
        instead of being compared with where the signal was before the gap.
        The noise estimate is kept, so there is no new warm-up."""
        for s in self.stats.values():
            if s.n >= self.params.warmup:
                s.resync = True

    @staticmethod
    def _reset(s: MetricStats) -> None:
        s.fast = s.slow = s.var = 0.0
        s.n = s.flagged_run = s.drift_run = 0
        s.drifting = False

    def observe(self, metric: str, value: float | None) -> list[Detection]:
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return []
        self.last_z = None
        p = self.params
        s = self.stats.setdefault(metric, MetricStats())
        found: list[Detection] = []
        if s.resync:
            s.fast = s.slow = value
            s.last, s.repeats, s.flagged_run, s.drift_run, s.drifting, s.resync = value, 0, 0, 0, False, False
            return found

        repeated = s.last is not None and value == s.last
        s.repeats = s.repeats + 1 if repeated else 0
        s.last = value
        if s.repeats == p.stuck_after_for(metric):
            found.append(Detection(metric, value, "stuck", float(s.repeats)))
        if repeated:
            return found  # a frozen value says nothing about the real signal

        residual = value - s.fast
        if s.n < p.warmup:
            if s.n > 0:
                s.var += (residual * residual - s.var) / s.n
            s.fast = _ewma(s.fast, value, max(p.fast_alpha, 1.0 / (s.n + 1)))
            s.slow = _ewma(s.slow, value, 1.0 / (s.n + 1))
            s.n += 1
            return found

        std = max(math.sqrt(s.var), p.min_std.get(metric, 1e-9))

        # Spikes: one reading far from where the signal just was.
        z = residual / std
        self.last_z = z
        threshold = p.threshold_for(metric)
        if abs(z) >= threshold and abs(value - s.slow) / std < p.drift_threshold:
            # A jump back to the long-run level (a drift being reset) is a recovery, not a spike.
            s.fast, s.drifting, s.drift_run, s.flagged_run = value, False, 0, 0
            return found
        if abs(z) >= threshold:
            s.flagged_run += 1
            if s.flagged_run == 1:
                found.append(Detection(metric, value, "zscore", z))
            if s.flagged_run >= p.shift_after:  # not a spike: the level has moved
                s.fast, s.flagged_run = value, 0
            return found
        s.flagged_run = 0
        s.var = _ewma(s.var, residual * residual, p.var_alpha)
        s.fast = _ewma(s.fast, value, p.fast_alpha)
        s.n += 1

        # Drift: the recent level pulling away from the long-run level.
        gap = (s.fast - s.slow) / std
        if not s.drifting and abs(gap) >= p.drift_threshold:
            s.drifting = True
            found.append(Detection(metric, value, "drift", gap))
        elif s.drifting and abs(gap) < p.drift_threshold / 2:
            s.drifting = False
            s.drift_run = 0
        if s.drifting:
            s.drift_run += 1
            if s.drift_run >= p.relearn_after:  # a lasting shift: accept it
                s.slow, s.drifting, s.drift_run = s.fast, False, 0
            return found

        s.slow = _ewma(s.slow, value, p.slow_alpha)
        return found

    def level_gap(self, metric: str) -> float | None:
        """How far the recent level (fast average) is from the long-run level (slow
        average), in noise standard deviations; None while warming up or re-levelling.
        One device's gap is noisy; many devices' gaps moving together is a site event."""
        s = self.stats.get(metric)
        if s is None or s.n < self.params.warmup or s.resync:
            return None
        std = max(math.sqrt(s.var), self.params.min_std.get(metric, 1e-9))
        return (s.fast - s.slow) / std

    def observe_reading(self, reading: dict) -> list[Detection]:
        found: list[Detection] = []
        for metric in METRICS:
            found.extend(self.observe(metric, reading.get(metric)))
        return found

    def to_json(self) -> str:
        return json.dumps(
            {
                "stats": {m: asdict(s) for m, s in self.stats.items()},
                "last_seen_ms": self.last_seen_ms,
                "site": self.site,
                "device_type": self.device_type,
                "offline": self.offline,
                "source": self.source,
            },
            separators=(",", ":"),
        )

    @classmethod
    def from_json(cls, text: str, params: DetectorParams = DetectorParams()) -> DeviceDetector:
        data = json.loads(text)
        det = cls(params)
        det.stats = {m: MetricStats(**s) for m, s in data["stats"].items()}
        det.last_seen_ms = data["last_seen_ms"]
        det.site = data["site"]
        det.device_type = data["device_type"]
        det.offline = data["offline"]
        det.source = data.get("source", "kafka")
        return det
