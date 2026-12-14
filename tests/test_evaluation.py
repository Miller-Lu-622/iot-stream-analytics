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
