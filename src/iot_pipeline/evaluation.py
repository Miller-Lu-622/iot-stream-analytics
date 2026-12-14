"""Score detected anomalies against the simulator's fault labels.

* Recall is per fault episode: a spike, drift or stuck episode counts as caught
  if any alert was raised on one of its readings; a dropout counts as caught if
  the device got an ``offline`` alert during the gap.
* Precision is per alert: an alert is true if it was raised on a faulty
  reading, or (for ``offline``) if it falls inside a real dropout.
* Delay is how far into an episode the first alert came, in event time.
"""
from __future__ import annotations

import pandas as pd

from iot_pipeline import FAULT_KINDS


def episodes_from_faults(faults: pd.DataFrame) -> pd.DataFrame:
    """Collapse per-batch fault rows (device_id, kind, fault_id, first_ms) into one row per episode."""
    if faults.empty:
        return pd.DataFrame(columns=["kind", "fault_id", "device_id", "first_ms"])
    return (
        faults.groupby(["kind", "fault_id"], as_index=False)
        .agg(device_id=("device_id", "first"), first_ms=("first_ms", "min"))
    )


def _dropout_match(offline: pd.DataFrame, episodes: pd.DataFrame, lookback_ms: int) -> pd.Series:
    """For each offline alert, whether a dropout on that device ended within lookback after it."""
    drops = episodes[episodes["kind"] == "dropout"]
    matched = []
    for device, event_ms in zip(offline["device_id"], offline["event_ms"], strict=True):
        ends = drops.loc[drops["device_id"] == device, "first_ms"]
        matched.append(bool(((ends >= event_ms) & (ends <= event_ms + lookback_ms)).any()))
    return pd.Series(matched, index=offline.index, dtype=bool)


def evaluate(
    faults: pd.DataFrame,
    anomalies: pd.DataFrame,
    *,
    dropout_lookback_ms: int = 180_000,
    precision_window: tuple[int, int] | None = None,
    dropout_faults: pd.DataFrame | None = None,
) -> dict:
    """Recall over the episodes in ``faults``; precision over all alerts, or only
    those with ``event_ms`` inside ``precision_window`` when it is given."""
    all_faults = faults if dropout_faults is None else pd.concat([faults, dropout_faults])
    episodes = episodes_from_faults(faults)
    anomalies = anomalies.copy()
    if anomalies.empty:
        anomalies = pd.DataFrame(columns=["device_id", "kind", "fault", "fault_id", "event_ms"])
    point = anomalies[anomalies["kind"] != "offline"]
    offline = anomalies[anomalies["kind"] == "offline"]

    first_alert = point[point["fault_id"] >= 0].groupby("fault_id")["event_ms"].min()

    rows = []
    for kind in FAULT_KINDS:
        ep = episodes[episodes["kind"] == kind]
        delay = None
        if kind == "dropout":
            caught = [
                bool(((offline["device_id"] == d) & (offline["event_ms"] <= t)
                      & (offline["event_ms"] >= t - dropout_lookback_ms)).any())
                for d, t in zip(ep["device_id"], ep["first_ms"], strict=True)
            ]
        else:
            caught = list(ep["fault_id"].isin(first_alert.index))
            hits = ep[ep["fault_id"].isin(first_alert.index)]
            if len(hits):
                delays = first_alert.loc[hits["fault_id"]].to_numpy() - hits["first_ms"].to_numpy()
                delay = float(pd.Series(delays).median()) / 1000.0
        n = len(ep)
        rows.append(
            {
                "kind": kind,
                "episodes": n,
                "caught": int(sum(caught)),
                "recall": (sum(caught) / n) if n else None,
                "median_delay_s": delay,
            }
        )

    if precision_window is not None:
        lo, hi = precision_window
        point = point[(point["event_ms"] >= lo) & (point["event_ms"] <= hi)]
        offline = offline[(offline["event_ms"] >= lo) & (offline["event_ms"] <= hi)]
    # Offline alerts are matched against every dropout seen, including ones outside the recall set.
    all_episodes = episodes_from_faults(all_faults)
    true_point = int((point["fault"].fillna("") != "").sum())
    true_offline = int(_dropout_match(offline, all_episodes, dropout_lookback_ms).sum()) if len(offline) else 0
    alerts = len(point) + len(offline)
    true_alerts = true_point + true_offline
    return {
        "per_kind": pd.DataFrame(rows),
        "alerts": alerts,
        "true_alerts": true_alerts,
        "false_alerts": alerts - true_alerts,
        "precision": (true_alerts / alerts) if alerts else None,
    }
