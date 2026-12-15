"""Score detected anomalies against the simulator's fault labels.

* Recall is per fault episode: a spike, drift or stuck episode counts as caught
  if any alert was raised on one of its readings; a dropout counts as caught if
  the device got an ``offline`` alert during the gap.
* Precision is per alert: an alert is true if it was raised on a faulty
  reading, or (for ``offline``) if it falls inside a real dropout.
* Delay is how far into an episode the first alert came, in event time.
* ``outage`` episodes (a whole site down) are scored like dropouts per device;
  ``evaluate_sites`` scores the site-level ``site_outage`` alerts.
* ``site_event`` episodes (one metric moving across a site) are scored per
  site by ``evaluate_site_events`` against ``site_event`` alerts.
"""
from __future__ import annotations

import pandas as pd

from iot_pipeline import FAULT_KINDS, OUTAGE

SILENT_KINDS = ("dropout", OUTAGE)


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
    drops = episodes[episodes["kind"].isin(SILENT_KINDS)]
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
    kinds = list(FAULT_KINDS) + ([OUTAGE] if (episodes["kind"] == OUTAGE).any() else [])
    for kind in kinds:
        ep = episodes[episodes["kind"] == kind]
        delay = None
        if kind in SILENT_KINDS:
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


def evaluate_sites(
    outages: pd.DataFrame,
    site_alerts: pd.DataFrame,
    *,
    lookback_ms: int = 180_000,
    precision_window: tuple[int, int] | None = None,
) -> dict:
    """Site-level scoring.

    ``outages``: per-device outage episodes (site, first_ms = when the device
    came back). Devices of one outage come back on the same tick, so one
    (site, first_ms) is one site outage. ``site_alerts``: firing
    ``site_outage`` alerts (site, event_ms). An outage is caught if its site got
    an alert in the ``lookback_ms`` before it ended; an alert is true if it
    belongs to some outage.
    """
    if outages.empty:
        events = pd.DataFrame(columns=["site", "first_ms", "devices"])
    else:
        events = outages.groupby(["site", "first_ms"], as_index=False).agg(devices=("first_ms", "size"))
    alerts = site_alerts if not site_alerts.empty else pd.DataFrame(columns=["site", "event_ms"])

    def covers(site, t0, t1):
        a = alerts[alerts["site"] == site]
        return bool(((a["event_ms"] >= t0) & (a["event_ms"] <= t1)).any())

    caught = [covers(s, t - lookback_ms, t) for s, t in zip(events["site"], events["first_ms"], strict=True)]
    scored = alerts
    if precision_window is not None:
        lo, hi = precision_window
        scored = alerts[(alerts["event_ms"] >= lo) & (alerts["event_ms"] <= hi)]
    true_alerts = sum(
        bool(((events["site"] == s) & (events["first_ms"] >= t) & (events["first_ms"] <= t + lookback_ms)).any())
        for s, t in zip(scored["site"], scored["event_ms"], strict=True)
    )
    return {
        "outages": len(events),
        "caught": int(sum(caught)),
        "recall": (sum(caught) / len(events)) if len(events) else None,
        "alerts": len(scored),
        "true_alerts": int(true_alerts),
        "precision": (true_alerts / len(scored)) if len(scored) else None,
    }


def evaluate_site_events(
    events: pd.DataFrame,
    alerts: pd.DataFrame,
    *,
    grace_ms: int = 120_000,  # gateway sites' readings reach Spark up to ~75 s late
    precision_window: tuple[int, int] | None = None,
    all_events: pd.DataFrame | None = None,
) -> dict:
    """``events``: one row per site event (site, first_ms, last_ms: first and last
    labelled reading). ``alerts``: firing ``site_event`` alerts (site, event_ms).
    An event is caught by an alert for its site between its start and
    ``grace_ms`` after its end; an alert is true if it falls in such a span of
    any event in ``all_events`` (default ``events``), so an alert for an event
    that began before the scored window is not counted false."""
    known = events if all_events is None else all_events
    alerts = alerts if not alerts.empty else pd.DataFrame(columns=["site", "event_ms"])
    caught, delays = 0, []
    for site, t0, t1 in zip(events["site"], events["first_ms"], events["last_ms"], strict=True):
        hit = alerts[(alerts["site"] == site) & (alerts["event_ms"] >= t0) & (alerts["event_ms"] <= t1 + grace_ms)]
        if len(hit):
            caught += 1
            delays.append((hit["event_ms"].min() - t0) / 1000.0)
    scored = alerts
    if precision_window is not None:
        lo, hi = precision_window
        scored = alerts[(alerts["event_ms"] >= lo) & (alerts["event_ms"] <= hi)]
    true_alerts = sum(
        bool(((known["site"] == s) & (known["first_ms"] <= t) & (known["last_ms"] + grace_ms >= t)).any())
        for s, t in zip(scored["site"], scored["event_ms"], strict=True)
    )
    n = len(events)
    return {
        "events": n,
        "caught": caught,
        "recall": caught / n if n else None,
        "median_delay_s": float(pd.Series(delays).median()) if delays else None,
        "alerts": len(scored),
        "true_alerts": int(true_alerts),
        "precision": true_alerts / len(scored) if len(scored) else None,
    }
