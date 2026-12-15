"""Replay the simulator through the detector without Kafka or Spark.

Runs the same fleet, fault injection and per-device state function as the
streaming job, in simulated time, and scores the alerts against the fault
labels. Like the live pipeline, the fleet is already running when detection
starts (so some faults are in progress), and a share of readings arrives late.
Useful for tuning detector parameters in seconds rather than minutes.

    python -m iot_pipeline.replay --devices 100 --minutes 60
"""
from __future__ import annotations

import argparse
import random
from collections import defaultdict

import pandas as pd

from iot_pipeline import SITE_EVENT
from iot_pipeline.checks import CheckRules, SiteCorrelation
from iot_pipeline.detector import DetectorParams
from iot_pipeline.devices import FaultConfig, SiteEvents, build_fleet
from iot_pipeline.evaluation import evaluate, evaluate_site_events
from iot_pipeline.stateful import make_detect_fn


class _State:
    def __init__(self):
        self.value = None
        self.hasTimedOut = False

    @property
    def exists(self):
        return self.value is not None

    @property
    def get(self):
        return self.value

    def update(self, value):
        self.value = value

    def setTimeoutDuration(self, ms):
        pass


def replay(
    devices: int = 100,
    minutes: float = 60,
    rate_hz: float = 5,
    batch_seconds: float = 2,
    offline_after_ms: int = 30_000,
    seed: int = 7,
    fault_rate: float = 0.0005,
    late_fraction: float = 0.005,
    head_start_seconds: float = 60,
    params: DetectorParams | None = None,
    by_type: dict[str, DetectorParams] | None = None,
    quirks: bool = True,
    keep_readings: bool = False,
    site_event_every_minutes: float = 0,
) -> dict:
    """Score the detector on a simulated run. ``by_type``: parameters per device
    type (e.g. from ``tuning.learn``); ``keep_readings``: also return every
    reading, to learn parameters from."""
    fleet = build_fleet(devices, 8, seed=seed, faults=FaultConfig(rate=fault_rate), quirks=quirks)
    detect = make_detect_fn(params or DetectorParams(), offline_after_ms, by_type=by_type,
                            emit_levels=site_event_every_minutes > 0)
    site_events = SiteEvents(fleet, site_event_every_minutes, seed=seed + 3)
    correlation = SiteCorrelation(CheckRules())
    site_alerts: list[tuple[str, int]] = []
    site_log: list = []
    event_log: list = []
    spans: dict[int, list] = {}
    kept: list[dict] = []
    states = defaultdict(_State)
    last_seen_wall: dict[str, int] = {}
    step = int(1000 / rate_hz)
    rng = random.Random(seed + 1)
    origin = 1_700_000_000_000
    for now in range(origin, origin + int(head_start_seconds * 1000), step):
        for device in fleet:  # the fleet runs before detection starts
            device.reading(now)
    start = origin + int(head_start_seconds * 1000)
    # Faults already under way when detection starts are not scored: a device that went
    # silent before Spark ever heard from it cannot be reported offline.
    in_progress = {d.active.fault_id for d in fleet if d.active is not None}
    end = start + int(minutes * 60_000)
    batch_ms = int(batch_seconds * 1000)
    faults, alerts = [], []
    delayed: list[tuple[int, dict]] = []

    t = start
    while t < end:
        pending = defaultdict(list)
        batch_end = t + batch_ms
        for now in range(t, min(batch_end, end), step):
            started = site_events.tick(now, step)
            if started:
                event_log.append((now, *started))
            for device in fleet:
                r = device.reading(now)
                if r is None:
                    continue
                if r["fault"] == SITE_EVENT:
                    span = spans.setdefault(r["fault_id"], [r["site"], r["ts"], r["ts"]])
                    span[2] = r["ts"]
                elif r["fault"]:
                    faults.append((r["device_id"], r["fault"], r["fault_id"], r["ts"]))
                if keep_readings:
                    kept.append(r)
                if rng.random() < late_fraction:
                    delayed.append((now + rng.randint(2000, 15000), r))
                else:
                    pending[r["device_id"]].append(r)
        due = [r for at, r in delayed if at < batch_end]
        delayed = [(at, r) for at, r in delayed if at >= batch_end]
        for r in due:
            pending[r["device_id"]].append(r)
        levels = []
        for device in fleet:
            did = device.device_id
            state = states[did]
            if did in pending:
                out = next(detect((did,), iter([pd.DataFrame(pending[did])]), state))
                last_seen_wall[did] = batch_end
            elif state.exists and batch_end - last_seen_wall.get(did, batch_end) >= offline_after_ms:
                state.hasTimedOut = True
                out = next(detect((did,), iter([]), state))
                state.hasTimedOut = False
                last_seen_wall[did] = batch_end  # timeout fires once until heard from again
            else:
                continue
            for rec in out.to_dict("records"):
                if rec["kind"] == "level":
                    levels.append((rec["site"], rec["device_id"], rec["metric"], rec["score"]))
                else:
                    alerts.append(rec)
        for a in correlation.levels(levels, batch_end):
            if a.state == "firing":
                site_alerts.append((a.subject.split("/")[0], batch_end))
                site_log.append(a)
        t = batch_end

    fault_df = pd.DataFrame(faults, columns=["device_id", "kind", "fault_id", "first_ms"])
    fault_df = fault_df[~fault_df["fault_id"].isin(in_progress)]
    alert_df = pd.DataFrame(alerts)
    if alert_df.empty:
        alert_df = pd.DataFrame(columns=["device_id", "kind", "fault", "fault_id", "event_ms"])
    result = evaluate(fault_df, alert_df[["device_id", "kind", "fault", "fault_id", "event_ms"]])
    result["readings"] = int(devices * minutes * 60 * rate_hz)
    if keep_readings:
        result["history"] = pd.DataFrame(kept)
    if site_event_every_minutes:
        ev = pd.DataFrame([(s, a, b) for s, a, b in spans.values() if a >= start],
                          columns=["site", "first_ms", "last_ms"])
        result["site_alert_log"] = site_log
        result["site_event_log"] = event_log
        result["site_event_spans"] = ev
        result["site_events"] = evaluate_site_events(ev, pd.DataFrame(site_alerts, columns=["site", "event_ms"]),
                                                     precision_window=(start, end))
    result["alert_kinds"] = alert_df["kind"].value_counts().to_dict()
    false = alert_df[(alert_df["kind"] != "offline") & (alert_df["fault"] == "")]
    result["false_by_kind"] = false["kind"].value_counts().to_dict()
    result["false_by_type"] = (
        false.groupby(["device_type", "metric", "kind"]).size().sort_values(ascending=False).to_dict()
        if len(false) else {}
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--devices", type=int, default=100)
    parser.add_argument("--minutes", type=float, default=60)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--site-events-every", type=float, default=0, help="minutes between site events (0: none)")
    parser.add_argument("--learn-minutes", type=float, default=0,
                        help="first simulate this long, learn parameters per device type from it, then score")
    args = parser.parse_args()
    by_type = None
    if args.learn_minutes:
        from iot_pipeline.tuning import learn, params_by_type

        history = replay(args.devices, args.learn_minutes, seed=args.seed + 100, keep_readings=True)["history"]
        learned = learn(history)
        print(learned.drop(columns=["readings"]).to_string(index=False), end="\n\n")
        by_type = params_by_type(learned)
    result = replay(args.devices, args.minutes, seed=args.seed, by_type=by_type,
                    site_event_every_minutes=args.site_events_every)
    print(result["per_kind"].to_string(index=False))
    print(f"\nreadings {result['readings']:,}  alerts {result['alerts']}  true {result['true_alerts']}  "
          f"false {result['false_alerts']}  precision {result['precision']:.1%}")
    print("alerts by kind:", result["alert_kinds"], " false by kind:", result["false_by_kind"])
    if "site_events" in result:
        print("site events:", result["site_events"])


if __name__ == "__main__":
    main()
