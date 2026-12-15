"""End-to-end detection quality on simulated data (no Kafka or Spark).

Guards against detector changes that quietly lose recall or add false alarms.
"""
from iot_pipeline.replay import replay


def test_detection_quality_on_simulated_fleet():
    # Without sensor quirks: those are what learnt parameters are for (test_tuning.py).
    result = replay(devices=20, minutes=15, seed=11, fault_rate=0.001, quirks=False)
    per = result["per_kind"].set_index("kind")
    assert (per["episodes"] > 0).all()
    for kind in ("spike", "drift", "stuck", "dropout"):
        assert per.loc[kind, "recall"] >= 0.85, per
    assert result["precision"] >= 0.90  # small sample: one alert moves this by >1 point


def test_learned_parameters_remove_false_alarms_from_sensor_quirks():
    from iot_pipeline.tuning import learn, params_by_type

    history = replay(devices=45, minutes=20, seed=5, keep_readings=True)["history"]
    learned = params_by_type(learn(history))
    fixed = replay(devices=45, minutes=12, seed=11)
    tuned = replay(devices=45, minutes=12, seed=11, by_type=learned)
    assert fixed["false_alerts"] >= 10  # knocks and a coarse thermometer
    assert tuned["false_alerts"] <= 0.7 * fixed["false_alerts"]
    assert tuned["true_alerts"] >= fixed["true_alerts"] * 0.95
