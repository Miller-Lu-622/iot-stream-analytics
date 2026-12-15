import pandas as pd

from iot_pipeline.evaluation import evaluate


def frame(rows, cols):
    return pd.DataFrame(rows, columns=cols)


FAULT_COLS = ["device_id", "kind", "fault_id", "first_ms"]
ALERT_COLS = ["device_id", "kind", "fault", "fault_id", "event_ms"]


def test_recall_precision_and_delay():
    faults = frame(
        [
            ("d1", "spike", 1, 1_000),
            ("d1", "drift", 2, 10_000),
            ("d1", "drift", 2, 12_000),  # same episode seen in a later batch
            ("d2", "stuck", 3, 20_000),
            ("d3", "dropout", 4, 200_000),  # device came back at 200 s
            ("d4", "dropout", 5, 300_000),
        ],
        FAULT_COLS,
    )
    alerts = frame(
        [
            ("d1", "zscore", "spike", 1, 1_000),
            ("d1", "zscore", "drift", 2, 16_000),
            ("d1", "zscore", "drift", 2, 17_000),
            ("d2", "zscore", "", -1, 50_000),  # false alarm
            ("d3", "offline", "", -1, 140_000),  # last seen before the gap
            ("d9", "offline", "", -1, 140_000),  # no dropout on d9: false
        ],
        ALERT_COLS,
    )
    result = evaluate(faults, alerts)
    per = result["per_kind"].set_index("kind")
    assert per.loc["spike", "recall"] == 1.0
    assert per.loc["drift", "recall"] == 1.0
    assert per.loc["drift", "median_delay_s"] == 6.0
    assert per.loc["stuck", "recall"] == 0.0
    assert per.loc["dropout", "episodes"] == 2 and per.loc["dropout", "caught"] == 1
    assert result["alerts"] == 6 and result["true_alerts"] == 4
    assert result["precision"] == 4 / 6


def test_empty_inputs():
    result = evaluate(frame([], FAULT_COLS), frame([], ALERT_COLS))
    assert result["alerts"] == 0 and result["precision"] is None
    assert (result["per_kind"]["episodes"] == 0).all()


def test_precision_window_and_extra_dropouts():
    faults = frame([("d1", "spike", 1, 10_000)], FAULT_COLS)
    later_dropout = frame([("d2", "dropout", 2, 400_000)], FAULT_COLS)  # came back after the window
    alerts = frame(
        [
            ("d1", "zscore", "spike", 1, 10_000),
            ("d1", "zscore", "", -1, 5_000_000),  # outside the window: not counted
            ("d2", "offline", "", -1, 290_000),  # inside, matches a dropout outside the recall set
        ],
        ALERT_COLS,
    )
    result = evaluate(faults, alerts, precision_window=(0, 300_000), dropout_faults=later_dropout)
    assert result["alerts"] == 2 and result["true_alerts"] == 2


def test_outage_episodes_and_site_scoring():
    from iot_pipeline.evaluation import evaluate_sites

    faults = frame([("a1", "outage", 10, 200_000), ("a2", "outage", 11, 200_000)], FAULT_COLS)
    alerts = frame([("a1", "offline", "", -1, 120_000)], ALERT_COLS)
    per = evaluate(faults, alerts)["per_kind"].set_index("kind")
    assert per.loc["outage", "episodes"] == 2 and per.loc["outage", "caught"] == 1
    assert evaluate(faults, alerts)["precision"] == 1.0

    outages = pd.DataFrame({"site": ["s1", "s1", "s2"], "first_ms": [200_000, 200_000, 500_000]})
    site_alerts = pd.DataFrame({"site": ["s1", "s3"], "event_ms": [150_000, 150_000]})
    r = evaluate_sites(outages, site_alerts)
    assert (r["outages"], r["caught"], r["alerts"], r["true_alerts"]) == (2, 1, 2, 1)


def test_site_events_scored_per_site_with_grace_after_the_end():
    from iot_pipeline.evaluation import evaluate_site_events

    events = pd.DataFrame({"site": ["a", "b"], "first_ms": [0, 1000], "last_ms": [200_000, 201_000]})
    alerts = pd.DataFrame({"site": ["a", "b", "c"], "event_ms": [45_000, 250_000, 50_000]})
    r = evaluate_site_events(events, alerts, grace_ms=60_000)
    assert r["events"] == 2 and r["caught"] == 2 and r["median_delay_s"] == (45 + 249) / 2
    assert r["alerts"] == 3 and r["true_alerts"] == 2
