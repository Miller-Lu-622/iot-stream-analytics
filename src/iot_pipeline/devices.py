"""Simulated IoT devices with labelled fault injection.

Every reading carries the ground truth of the fault active on it (if any), so
the streaming job's detection quality can be measured rather than eyeballed.

Fault kinds:

* ``spike``: one reading of one metric jumps by 8-15 noise standard deviations.
* ``drift``: one metric slides away from normal over a few hundred readings,
  then snaps back (a sensor losing calibration, then being reset).
* ``stuck``: one metric repeats the same value (a frozen sensor).
* ``dropout``: the device goes silent for 45-90 s. The first reading after
  the gap carries the label, since there are no readings during it.

Fleet-level problems:

* ``outage``: every device at one site goes silent together for 60-120 s (a
  gateway or power failure), labelled like a dropout on each device
  (``SiteOutages``).
* ``site_event``: one metric of every device at one site moves together by
  4 noise standard deviations (each device's own), ramping up over a minute,
  holding 90 s and ramping back (a cooling failure, a voltage sag). Too small
  for any one device's detector; visible across the site (``SiteEvents``).
* clock offset: a device's clock can run behind or ahead (``clock_offset_ms``),
  so its timestamps are off while its readings are otherwise normal.

Sensor quirks (``QUIRKS``), part of normal behaviour and never labelled:

* freezer temperature sensors report in 0.25 degree steps, so a steady
  reading repeats itself for a while, which a fixed ``stuck`` rule mistakes
  for a frozen sensor;
* pump vibration has mechanical knocks: now and then one reading 4.5-6.5
  noise standard deviations out, which a fixed spike threshold reports.

They differ by device type and metric, which is what the detector parameters
learnt from history (``tuning.py``) are for.
"""
from __future__ import annotations

import itertools
import math
import random
from collections.abc import Callable
from dataclasses import dataclass

from iot_pipeline import FAULT_KINDS, METRICS, OUTAGE, SITE_EVENT

# metric -> (baseline, daily-cycle amplitude, noise std)
PROFILES: dict[str, dict[str, tuple[float, float, float]]] = {
    "hvac": {
        "temperature": (21.0, 2.0, 0.15),
        "humidity": (45.0, 5.0, 0.5),
        "vibration": (0.8, 0.1, 0.05),
        "power": (3.2, 0.6, 0.08),
    },
    "pump": {
        "temperature": (38.0, 3.0, 0.25),
        "humidity": (60.0, 4.0, 0.6),
        "vibration": (4.5, 0.5, 0.2),
        "power": (7.5, 1.0, 0.15),
    },
    "freezer": {
        "temperature": (-18.0, 1.0, 0.1),
        "humidity": (30.0, 3.0, 0.4),
        "vibration": (0.4, 0.05, 0.03),
        "power": (1.8, 0.3, 0.05),
    },
}


@dataclass(frozen=True)
class SensorQuirks:
    resolution: float = 0.0  # readings come in steps of this size (0: full precision)
    knock_rate: float = 0.0  # chance per reading of a mechanical knock
    knock_sigma: tuple[float, float] = (4.5, 6.5)  # knock size, in noise std


QUIRKS: dict[tuple[str, str], SensorQuirks] = {
    ("freezer", "temperature"): SensorQuirks(resolution=0.25),
    ("pump", "vibration"): SensorQuirks(knock_rate=0.0003),
}
NO_QUIRKS = SensorQuirks()


@dataclass(frozen=True)
class FaultConfig:
    rate: float = 0.0005  # chance per reading that a new fault starts
    weights: tuple[float, float, float, float] = (0.4, 0.25, 0.2, 0.15)  # spike, drift, stuck, dropout
    drift_readings: tuple[int, int] = (100, 300)
    drift_sigma: float = 12.0  # offset at the end of a drift, in noise std
    stuck_readings: tuple[int, int] = (40, 120)
    dropout_seconds: tuple[float, float] = (45.0, 90.0)
    spike_sigma: tuple[float, float] = (8.0, 15.0)


@dataclass(frozen=True)
class _SiteShift:
    metric: str
    start_ms: int
    ramp_ms: int
    hold_ms: int
    sigma: float  # signed, in noise standard deviations
    fault_id: int

    @property
    def end_ms(self) -> int:
        return self.start_ms + 2 * self.ramp_ms + self.hold_ms

    def share(self, now_ms: int) -> float:
        """How much of the full shift applies at ``now_ms`` (0 to 1)."""
        t = now_ms - self.start_ms
        if t < 0 or t >= 2 * self.ramp_ms + self.hold_ms:
            return 0.0
        if t < self.ramp_ms:
            return t / self.ramp_ms
        if t < self.ramp_ms + self.hold_ms:
            return 1.0
        return 1.0 - (t - self.ramp_ms - self.hold_ms) / self.ramp_ms


@dataclass
class _ActiveFault:
    kind: str
    fault_id: int
    metric: str
    total: int = 1
    remaining: int = 1
    sign: float = 1.0
    magnitude: float = 0.0
    frozen: float | None = None
    until_ms: int = 0


class Device:
    def __init__(
        self,
        device_id: str,
        site: str,
        device_type: str,
        rng: random.Random,
        faults: FaultConfig = FaultConfig(),
        next_fault_id: Callable[[], int] | None = None,
        cycle_seconds: float = 3600.0,
        quirks: bool = True,
    ):
        if device_type not in PROFILES:
            raise ValueError(f"unknown device type {device_type!r}")
        self.device_id = device_id
        self.site = site
        self.device_type = device_type
        self.profile = PROFILES[device_type]
        self.rng = rng
        self.faults = faults
        self.next_fault_id = next_fault_id or itertools.count(1).__next__
        self.cycle_ms = cycle_seconds * 1000.0
        self.phase = rng.uniform(0, 2 * math.pi)
        self.seq = 0
        self.active: _ActiveFault | None = None
        self.clock_offset_ms = 0  # added to the timestamps this device reports
        self.site_shift: _SiteShift | None = None
        self.quirks = {m: (QUIRKS.get((device_type, m), NO_QUIRKS) if quirks else NO_QUIRKS) for m in METRICS}

    def start_outage(self, until_ms: int, fault_id: int) -> None:
        """Go silent until ``until_ms`` because the whole site is down."""
        self.active = _ActiveFault(kind=OUTAGE, fault_id=fault_id, metric="", until_ms=until_ms)

    def _normal(self, metric: str, now_ms: int) -> float:
        base, amplitude, noise = self.profile[metric]
        cycle = amplitude * math.sin(2 * math.pi * now_ms / self.cycle_ms + self.phase)
        value = base + cycle + self.rng.gauss(0.0, noise)
        q = self.quirks[metric]
        if q.knock_rate and self.rng.random() < q.knock_rate:
            value += self.rng.choice((-1.0, 1.0)) * self.rng.uniform(*q.knock_sigma) * noise
        return value

    def _start_fault(self, now_ms: int) -> None:
        kind = self.rng.choices(FAULT_KINDS, weights=self.faults.weights)[0]
        fault = _ActiveFault(
            kind=kind,
            fault_id=self.next_fault_id(),
            metric=self.rng.choice(METRICS),
            sign=self.rng.choice((-1.0, 1.0)),
        )
        if kind == "spike":
            fault.magnitude = self.rng.uniform(*self.faults.spike_sigma)
        elif kind == "drift":
            fault.total = fault.remaining = self.rng.randint(*self.faults.drift_readings)
            fault.magnitude = self.faults.drift_sigma
        elif kind == "stuck":
            fault.total = fault.remaining = self.rng.randint(*self.faults.stuck_readings)
        else:  # dropout
            fault.until_ms = now_ms + int(1000 * self.rng.uniform(*self.faults.dropout_seconds))
        self.active = fault

    def reading(self, now_ms: int) -> dict | None:
        """The reading at ``now_ms``, or None while the device is silent."""
        label = ("", -1)
        if self.active is not None and self.active.kind in ("dropout", OUTAGE):
            if now_ms < self.active.until_ms:
                return None
            label = (self.active.kind, self.active.fault_id)
            self.active = None
        elif self.active is None and self.rng.random() < self.faults.rate:
            self._start_fault(now_ms)
            if self.active.kind == "dropout":
                return None

        values = {m: self._normal(m, now_ms) for m in METRICS}
        shift = self.site_shift
        shifted = 0.0
        if shift is not None:
            shifted = shift.share(now_ms)
            values[shift.metric] += shift.sigma * shifted * self.profile[shift.metric][2]
            if now_ms >= shift.end_ms:
                self.site_shift = None
        fault = self.active
        if fault is not None:
            noise = self.profile[fault.metric][2]
            if fault.kind == "spike":
                values[fault.metric] += fault.sign * fault.magnitude * noise
            elif fault.kind == "drift":
                progress = (fault.total - fault.remaining + 1) / fault.total
                values[fault.metric] += fault.sign * fault.magnitude * noise * progress
            elif fault.kind == "stuck":
                if fault.frozen is None:
                    fault.frozen = round(values[fault.metric], 4)
                values[fault.metric] = fault.frozen
            label = (fault.kind, fault.fault_id)
            fault.remaining -= 1
            if fault.remaining <= 0:
                self.active = None

        if label[0] == "" and shifted > 0:
            label = (SITE_EVENT, shift.fault_id)
        self.seq += 1
        reading = {
            "device_id": self.device_id,
            "site": self.site,
            "device_type": self.device_type,
            "ts": now_ms + self.clock_offset_ms,
            "seq": self.seq,
            "fault": label[0],
            "fault_id": label[1],
        }
        for m, v in values.items():
            step = self.quirks[m].resolution
            reading[m] = round(round(v / step) * step if step else v, 4)
        return reading


def build_fleet(
    devices: int,
    sites: int,
    seed: int = 7,
    faults: FaultConfig = FaultConfig(),
    quirks: bool = True,
) -> list[Device]:
    """A reproducible fleet spread over ``sites`` sites and all device types."""
    rng = random.Random(seed)
    counter = itertools.count(1)
    types = sorted(PROFILES)
    fleet = []
    for i in range(devices):
        fleet.append(
            Device(
                device_id=f"dev-{i:05d}",
                site=f"site-{i % sites:02d}",
                device_type=types[i % len(types)],
                rng=random.Random(rng.random()),
                faults=faults,
                next_fault_id=counter.__next__,
                quirks=quirks,
            )
        )
    return fleet


class SiteOutages:
    """Takes a whole site offline now and then: on average once every
    ``every_minutes`` across the fleet, for ``seconds`` (a range)."""

    def __init__(
        self,
        fleet: list[Device],
        every_minutes: float,
        seconds: tuple[float, float] = (60.0, 120.0),
        seed: int = 11,
    ):
        self.by_site: dict[str, list[Device]] = {}
        for d in fleet:
            self.by_site.setdefault(d.site, []).append(d)
        self.every_ms = every_minutes * 60_000
        self.seconds = seconds
        self.rng = random.Random(seed)
        self.next_fault_id = fleet[0].next_fault_id if fleet else itertools.count(1).__next__
        self.down_until: dict[str, int] = {}

    def tick(self, now_ms: int, step_ms: float) -> str | None:
        """Call once per simulator tick; returns the site that just went down, if any."""
        if self.every_ms <= 0 or self.rng.random() >= step_ms / self.every_ms:
            return None
        up = sorted(s for s in self.by_site if self.down_until.get(s, 0) <= now_ms)
        if not up:
            return None
        site = self.rng.choice(up)
        until = now_ms + int(1000 * self.rng.uniform(*self.seconds))
        self.down_until[site] = until
        for d in self.by_site[site]:
            d.start_outage(until, self.next_fault_id())
        return site


class SiteEvents:
    """Now and then (on average once every ``every_minutes`` across the fleet)
    one metric of every device at one site moves together: ``sigma`` noise
    standard deviations of each device, ramping up over ``ramp_s``, holding
    ``hold_s`` and ramping back down. A site has one event at a time."""

    METRICS = ("temperature", "power")

    def __init__(
        self,
        fleet: list[Device],
        every_minutes: float,
        sigma: float = 4.0,
        ramp_s: float = 60.0,
        hold_s: float = 90.0,
        seed: int = 13,
    ):
        self.by_site: dict[str, list[Device]] = {}
        for d in fleet:
            self.by_site.setdefault(d.site, []).append(d)
        self.every_ms = every_minutes * 60_000
        self.sigma, self.ramp_ms, self.hold_ms = sigma, int(ramp_s * 1000), int(hold_s * 1000)
        self.rng = random.Random(seed)
        self.next_fault_id = fleet[0].next_fault_id if fleet else itertools.count(1).__next__
        self.busy_until: dict[str, int] = {}

    def tick(self, now_ms: int, step_ms: float) -> tuple[str, str, float] | None:
        """Call once per simulator tick; returns (site, metric, sigma) of an event that just started."""
        if self.every_ms <= 0 or self.rng.random() >= step_ms / self.every_ms:
            return None
        free = sorted(s for s in self.by_site if self.busy_until.get(s, 0) <= now_ms)
        if not free:
            return None
        site = self.rng.choice(free)
        metric = self.rng.choice(self.METRICS)
        sigma = self.rng.choice((-1.0, 1.0)) * self.sigma
        shift = _SiteShift(metric, now_ms, self.ramp_ms, self.hold_ms, sigma, self.next_fault_id())
        for d in self.by_site[site]:
            d.site_shift = shift
        self.busy_until[site] = shift.end_ms + 60_000
        return site, metric, sigma
