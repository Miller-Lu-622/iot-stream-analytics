import math
import random

import numpy as np
import pandas as pd

from iot_pipeline import METRICS
from iot_pipeline.detector import DetectorParams
from iot_pipeline.stateful import PARAM_INPUT_COLUMNS, params_from_columns
from iot_pipeline.tuning import combine, device_stats, learn, params_by_type


def fleet_history(devices=6, n=4000, seed=1, step=0.0, knock_rate=0.0):
    """Readings of one device type: temperature optionally quantized, vibration optionally knocky."""
    rng = random.Random(seed)
    rows = []
    for d in range(devices):
        for i in range(n):
            t = 20 + 0.5 * math.sin(i / 3000) + rng.gauss(0, 0.1)
            if step:
                t = round(round(t / step) * step, 4)
            v = 1 + rng.gauss(0, 0.05)
            if knock_rate and rng.random() < knock_rate:
                v += rng.choice((-1, 1)) * rng.uniform(4.5, 6.5) * 0.05
            rows.append({"device_id": f"d{d}", "device_type": "x", "ts": i * 200, "temperature": t,
                         "humidity": 50 + rng.gauss(0, 0.5), "vibration": v, "power": 3 + rng.gauss(0, 0.1)})
    return pd.DataFrame(rows)


def by_metric(learned):
    return learned.set_index("metric")


def test_gaussian_metrics_keep_the_defaults():
    got = by_metric(learn(fleet_history()))
    assert set(got.index) == set(METRICS)
    assert (got["threshold"] <= 5.6).all()
    assert (got["stuck_after"] == DetectorParams().stuck_after).all()


def test_coarse_sensor_gets_longer_stuck_limit_and_a_resolution_floor():
    got = by_metric(learn(fleet_history(step=0.25)))
    t = got.loc["temperature"]
    assert t.resolution == 0.25
    assert t.stuck_after > DetectorParams().stuck_after
    assert t.min_std >= 0.125
    assert got.loc["humidity", "stuck_after"] == DetectorParams().stuck_after


def test_knocks_raise_the_spike_threshold_above_them():
    got = by_metric(learn(fleet_history(devices=8, n=6000, knock_rate=0.003)))
    assert got.loc["vibration", "threshold"] > 6.5
    assert got.loc["humidity", "threshold"] < 6


def test_pooled_quantile_matches_all_readings():
    hist = fleet_history(devices=4, n=3000, knock_rate=0.003)
    stats = pd.concat([device_stats(g) for _, g in hist.groupby("device_id")], ignore_index=True)
    assert len(combine(stats)) == 4
    vib = stats[stats.metric == "vibration"]
    assert all(len(t) >= 5 and list(t) == sorted(t, reverse=True) for t in vib.z_top)
    assert np.isclose(combine(stats).set_index("metric").loc["vibration", "readings"], 12000)


def test_params_from_columns_and_by_type_agree():
    learned = learn(fleet_history(step=0.25))
    from_dict = params_by_type(learned)["x"]
    row = {}
    for r in learned.itertuples():
        row.update({f"threshold_{r.metric}": r.threshold, f"stuck_after_{r.metric}": float(r.stuck_after),
                    f"min_std_{r.metric}": r.min_std})
    from_cols = params_from_columns(DetectorParams(), row, {})
    for m in METRICS:
        assert from_cols.threshold_for(m) == from_dict.threshold_for(m)
        assert from_cols.stuck_after_for(m) == from_dict.stuck_after_for(m)
        assert from_cols.min_std[m] == from_dict.min_std[m]
    # No learnt values (a device type the table doesn't know yet): the defaults.
    assert params_from_columns(DetectorParams(), {c: math.nan for c in PARAM_INPUT_COLUMNS}, {}) == DetectorParams()
