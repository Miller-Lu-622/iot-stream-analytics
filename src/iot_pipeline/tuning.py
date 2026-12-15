"""Detector parameters learnt from history, per device type and metric.

The detector's defaults (``DetectorParams``) are one size for all: a spike is
5 noise standard deviations, a sensor is stuck after 25 equal readings. Real
sensors differ by type: a pump's vibration has mechanical knocks that are
normal for it, a freezer's thermometer reports in coarse steps so a steady
temperature repeats itself. This module looks at recent history and works out,
for every (device_type, metric):

* ``threshold``: where normal readings stop. The history is run through the
  detector itself, which gives every reading the z score the detector would
  judge it by. Scores of 8 and up are taken to be anomalies (the faults worth
  catching are that big) and left out; the 99.99th percentile of the rest,
  x 1.25, clamped to [5, 9], is the spike threshold. For Gaussian noise that
  stays at 5; knocks push it up.
* ``stuck_after``: 2 x the 99.9th percentile of the lengths of runs of
  equal readings, at least the default 25.
* ``min_std``: the floor of the noise estimate, half the noise scale or half
  the smallest step between readings (the sensor's resolution), whichever is
  larger, so one step of a coarse sensor is never a spike.

No fault labels are used: in production there are none. Faults are rare
(about 1 in 20,000 readings per metric) and the percentiles are chosen to sit
below them, so they barely move the result; spikes, at 8 standard deviations
and up, stay above any threshold this can produce.

Everything here is pandas, so the same code runs in the Spark batch job
(``applyInPandas`` per device, then ``combine`` in the driver) and in the
offline replay.
"""
from __future__ import annotations

import math
from dataclasses import replace

import numpy as np
import pandas as pd

from iot_pipeline import METRICS
from iot_pipeline.detector import DetectorParams, DeviceDetector

Z_CAP = 8.0  # scores from here up are anomalies, not part of normal behaviour
Z_QUANTILE = 0.9999
RUN_QUANTILE = 0.999
THRESHOLD_MARGIN = 1.25
THRESHOLD_RANGE = (5.0, 9.0)
STUCK_MARGIN = 2.0
MIN_TAIL = 20
TOP_SHARE = 0.001  # each device keeps this share of its largest values (plus a few), enough for the quantiles

DEVICE_STATS_SCHEMA = (
    "device_type string, metric string, readings long, scale double, step double, "
    "scored long, z_top array<double>, runs long, run_top array<long>"
)
PARAM_COLUMNS = [
    "device_type", "metric", "devices", "readings", "noise_scale", "resolution", "z_quantile", "run_quantile",
    "threshold", "stuck_after", "min_std",
]


def _top(values: np.ndarray, n_total: int) -> list:
    k = min(len(values), int(n_total * TOP_SHARE) + 5)
    return sorted(values.tolist(), reverse=True)[:k]


def _scores(readings: pd.DataFrame) -> dict[str, np.ndarray]:
    """|z| the detector gives each reading, per metric (spikes left in at up to ``Z_CAP``)."""
    det = DeviceDetector(replace(DetectorParams(), threshold=Z_CAP))
    out: dict[str, list[float]] = {m: [] for m in METRICS}
    for rec in readings[list(METRICS)].itertuples(index=False):
        for metric, value in zip(METRICS, rec, strict=True):
            det.observe(metric, value)
            if det.last_z is not None:
                out[metric].append(abs(det.last_z))
    return {m: np.asarray(v) for m, v in out.items()}


def device_stats(readings: pd.DataFrame) -> pd.DataFrame:
    """Statistics of one device's readings (columns ``ts``, ``device_type`` and the metrics)."""
    readings = readings.sort_values("ts", kind="stable").drop_duplicates("ts")
    device_type = str(readings["device_type"].iloc[0]) if len(readings) else ""
    scores = _scores(readings)
    rows = []
    for metric in METRICS:
        x = readings[metric].dropna().astype("float64").reset_index(drop=True)
        z = scores[metric]
        z = z[z < Z_CAP]
        steps = np.abs(np.diff(x.to_numpy()))
        steps = np.round(steps[steps > 0], 6)
        if len(z) < 100 or len(steps) == 0:
            continue
        runs = x.ne(x.shift()).cumsum().value_counts().to_numpy()
        moving = x[x.ne(x.shift())].to_numpy()
        diffs = np.diff(moving)
        scale = float(1.4826 * np.median(np.abs(diffs - np.median(diffs))) / math.sqrt(2))
        rows.append({
            "device_type": device_type, "metric": metric, "readings": int(len(x)), "scale": scale,
            "step": float(np.quantile(steps, 0.01)), "scored": int(len(z)), "z_top": _top(z, len(z)),
            "runs": int(len(runs)), "run_top": [int(v) for v in _top(runs, len(runs))],
        })
    return pd.DataFrame(rows, columns=["device_type", "metric", "readings", "scale", "step", "scored", "z_top",
                                       "runs", "run_top"])


def _pooled_quantile(tops: pd.Series, totals: pd.Series, q: float) -> float:
    """The q-quantile over all devices, from each device's largest values."""
    pooled = sorted((v for top in tops for v in top), reverse=True)
    if not pooled:
        return 0.0
    # At least MIN_TAIL values beyond it, so a short history gives a less extreme but stable quantile.
    k = max(MIN_TAIL, int(math.floor(int(totals.sum()) * (1 - q))))
    return float(pooled[min(k, len(pooled) - 1)])


def combine(stats: pd.DataFrame) -> pd.DataFrame:
    """Parameters per (device_type, metric) from the per-device statistics."""
    out = []
    for (device_type, metric), g in stats.groupby(["device_type", "metric"]):
        z_q = _pooled_quantile(g["z_top"], g["scored"], Z_QUANTILE)
        run_q = _pooled_quantile(g["run_top"], g["runs"], RUN_QUANTILE)
        scale = float(g["scale"].median())
        step = float(g["step"].median())
        lo, hi = THRESHOLD_RANGE
        out.append({
            "device_type": device_type, "metric": metric, "devices": int(len(g)), "readings": int(g["readings"].sum()),
            "noise_scale": scale, "resolution": step, "z_quantile": z_q, "run_quantile": run_q,
            "threshold": round(min(hi, max(lo, THRESHOLD_MARGIN * z_q)), 2),
            "stuck_after": int(max(DetectorParams().stuck_after, math.ceil(STUCK_MARGIN * run_q))),
            "min_std": round(max(0.5 * scale, 0.5 * step), 4),
        })
    return pd.DataFrame(out, columns=PARAM_COLUMNS)


def learn(readings: pd.DataFrame) -> pd.DataFrame:
    """Learn parameters from readings of many devices (columns ``device_id``, ``ts``, ``device_type``, metrics)."""
    parts = [device_stats(g) for _, g in readings.groupby("device_id")]
    parts = [p for p in parts if len(p)]
    return combine(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame(columns=PARAM_COLUMNS)


def params_by_type(learned: pd.DataFrame, base: DetectorParams | None = None) -> dict[str, DetectorParams]:
    """``DetectorParams`` per device type with the learnt per-metric values."""
    base = base or DetectorParams()
    out = {}
    for device_type, g in learned.groupby("device_type"):
        min_std = dict(base.min_std)
        min_std.update({r.metric: float(r.min_std) for r in g.itertuples()})
        out[device_type] = replace(
            base,
            min_std=min_std,
            metric_threshold={r.metric: float(r.threshold) for r in g.itertuples()},
            metric_stuck_after={r.metric: int(r.stuck_after) for r in g.itertuples()},
        )
    return out
