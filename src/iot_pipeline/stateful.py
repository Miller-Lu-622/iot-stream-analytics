"""The per-device state function for ``applyInPandasWithState``.

Spark groups each micro-batch by ``device_id`` and calls the function once per
device with that device's new readings and its saved ``DeviceDetector``. A
processing-time timeout fires when a device sends nothing for
``offline_after_ms``, which raises an ``offline`` alert. Devices whose readings
come in files (``source == "file"``) arrive in bursts a minute or more apart, so
they get their own, longer, ``file_offline_after_ms``.

With ``emit_levels`` the function also returns, once per device and batch, a
``level`` row per metric: the detector's level gap (``DeviceDetector.level_gap``)
as ``score``. These are not alerts; the streaming job compares them across a
site (``checks.SiteCorrelation``).

Detector parameters can differ by device type (``tuning.py``): either given as
a dict (offline replay), or carried on every reading as the columns
``PARAM_INPUT_COLUMNS``, which the streaming job joins on from the parameter
table. Readings without them use the defaults.

Nothing here imports Spark, so the logic is tested with a fake state object.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Iterator
from dataclasses import replace

import pandas as pd

from iot_pipeline import METRICS
from iot_pipeline.detector import DetectorParams, DeviceDetector

ANOMALY_COLUMNS = [
    "device_id", "site", "device_type", "event_ms", "metric", "value", "score", "kind", "fault", "fault_id",
    "source",
]
ANOMALY_SCHEMA = (
    "device_id string, site string, device_type string, event_ms long, metric string, "
    "value double, score double, kind string, fault string, fault_id long, source string"
)
STATE_SCHEMA = "detector string"
INPUT_COLUMNS = ["device_id", "site", "device_type", "ts", *METRICS, "fault", "fault_id", "source"]
PARAM_INPUT_COLUMNS = [f"{k}_{m}" for k in ("threshold", "stuck_after", "min_std") for m in METRICS]


def _missing(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def params_from_columns(base: DetectorParams, row: dict, cache: dict) -> DetectorParams:
    """``base`` with the per-metric values found in a reading's parameter columns."""
    values = tuple(row.get(c) for c in PARAM_INPUT_COLUMNS)
    if all(_missing(v) for v in values):
        return base
    if values not in cache:
        got = dict(zip(PARAM_INPUT_COLUMNS, values, strict=True))
        pick = {k: {m: got[f"{k}_{m}"] for m in METRICS if not _missing(got[f"{k}_{m}"])}
                for k in ("threshold", "stuck_after", "min_std")}
        min_std = dict(base.min_std)
        min_std.update({m: float(v) for m, v in pick["min_std"].items()})
        cache[values] = replace(
            base,
            min_std=min_std,
            metric_threshold={m: float(v) for m, v in pick["threshold"].items()},
            metric_stuck_after={m: int(v) for m, v in pick["stuck_after"].items()},
        )
    return cache[values]


def _frame(rows: list[dict]) -> pd.DataFrame:
    frame = pd.DataFrame(rows, columns=ANOMALY_COLUMNS)
    return frame.astype(
        {"event_ms": "int64", "value": "float64", "score": "float64", "fault_id": "int64"}
    )


def _offline_row(det: DeviceDetector, device_id: str, event_ms: int, score: float) -> dict:
    return {
        "device_id": device_id, "site": det.site, "device_type": det.device_type, "event_ms": int(event_ms),
        "metric": "", "value": math.nan, "score": score, "kind": "offline", "fault": "", "fault_id": -1,
        "source": det.source,
    }


def run_detector(
    det: DeviceDetector, device_id: str, readings: pd.DataFrame, gap_alert_ms: int | None = None
) -> list[dict]:
    """Run the readings through the detector. With ``gap_alert_ms``, a device
    that delivers files reports a silence after the fact: when its readings
    show a gap longer than that in event time, an ``offline`` alert dated at
    the last reading before the gap. (For devices on Kafka the processing-time
    timeout does this as it happens.)"""
    rows: list[dict] = []
    reported = det.offline  # the timeout already raised an offline alert for this silence
    for rec in readings.sort_values("ts", kind="stable").itertuples(index=False):
        det.site, det.device_type, det.offline = rec.site, rec.device_type, False
        det.source = getattr(rec, "source", None) or "kafka"
        if det.last_seen_ms is not None and int(rec.ts) <= det.last_seen_ms:
            continue  # arrived out of order: the detector works on the sequence; aggregates still count it
        gap = int(rec.ts) - det.last_seen_ms if det.last_seen_ms is not None else 0
        if gap_alert_ms and det.source == "file" and not reported and gap > gap_alert_ms:
            rows.append(_offline_row(det, device_id, det.last_seen_ms, gap / 1000.0))
        reported = False
        if det.last_seen_ms is not None and int(rec.ts) - det.last_seen_ms > det.params.resync_gap_ms:
            det.after_gap()
        det.last_seen_ms = int(rec.ts)
        for found in det.observe_reading({m: getattr(rec, m) for m in METRICS}):
            rows.append(
                {
                    "device_id": device_id,
                    "site": rec.site,
                    "device_type": rec.device_type,
                    "event_ms": int(rec.ts),
                    "metric": found.metric,
                    "value": float(found.value),
                    "score": float(found.score),
                    "kind": found.kind,
                    "fault": rec.fault or "",
                    "fault_id": int(rec.fault_id),
                    "source": det.source,
                }
            )
    return rows


def make_detect_fn(
    params: DetectorParams,
    offline_after_ms: int,
    file_offline_after_ms: int | None = None,
    by_type: dict[str, DetectorParams] | None = None,
    emit_levels: bool = False,
) -> Callable:
    cache: dict = {}

    def params_for(readings: pd.DataFrame) -> DetectorParams:
        if by_type is not None:
            return by_type.get(str(readings["device_type"].iloc[-1]), params)
        if PARAM_INPUT_COLUMNS[0] in readings.columns:
            return params_from_columns(params, readings.iloc[-1].to_dict(), cache)
        return params

    def quiet_limit(det: DeviceDetector) -> int:
        if det.source == "file" and file_offline_after_ms:
            return file_offline_after_ms
        return offline_after_ms

    def detect(key: tuple, batches: Iterable[pd.DataFrame], state) -> Iterator[pd.DataFrame]:
        device_id = key[0]
        if state.hasTimedOut:
            det = DeviceDetector.from_json(state.get[0], params)
            rows = []
            if not det.offline:
                det.offline = True
                rows.append(_offline_row(det, device_id, det.last_seen_ms or 0, quiet_limit(det) / 1000.0))
            # No new timeout: the next one is set when the device is heard from again.
            state.update((det.to_json(),))
            yield _frame(rows)
            return

        frames = [b for b in batches if len(b)]
        readings = pd.concat(frames, ignore_index=True) if frames else None
        use = params_for(readings) if readings is not None else params
        det = DeviceDetector.from_json(state.get[0], use) if state.exists else DeviceDetector(use)
        rows = run_detector(det, device_id, readings, gap_alert_ms=offline_after_ms) if readings is not None else []
        if emit_levels and readings is not None:
            for metric in METRICS:
                gap = det.level_gap(metric)
                if gap is not None:
                    rows.append({
                        "device_id": device_id, "site": det.site, "device_type": det.device_type,
                        "event_ms": int(det.last_seen_ms), "metric": metric, "value": det.stats[metric].fast,
                        "score": float(gap), "kind": "level", "fault": "", "fault_id": -1, "source": det.source,
                    })
        state.update((det.to_json(),))
        state.setTimeoutDuration(quiet_limit(det))
        yield _frame(rows)

    return detect
