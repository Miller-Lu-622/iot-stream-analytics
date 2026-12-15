"""The per-device state function for ``applyInPandasWithState``.

Spark groups each micro-batch by ``device_id`` and calls the function once per
device with that device's new readings and its saved ``DeviceDetector``. A
processing-time timeout fires when a device sends nothing for
``offline_after_ms``, which raises an ``offline`` alert. Devices whose readings
come in files (``source == "file"``) arrive in bursts a minute or more apart, so
they get their own, longer, ``file_offline_after_ms``.

Nothing here imports Spark, so the logic is tested with a fake state object.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Iterator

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
    params: DetectorParams, offline_after_ms: int, file_offline_after_ms: int | None = None
) -> Callable:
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

        det = DeviceDetector.from_json(state.get[0], params) if state.exists else DeviceDetector(params)
        frames = [b for b in batches if len(b)]
        rows = (run_detector(det, device_id, pd.concat(frames, ignore_index=True), gap_alert_ms=offline_after_ms)
                if frames else [])
        state.update((det.to_json(),))
        state.setTimeoutDuration(quiet_limit(det))
        yield _frame(rows)

    return detect
