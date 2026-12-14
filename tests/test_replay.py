"""End-to-end detection quality on simulated data (no Kafka or Spark).

Guards against detector changes that quietly lose recall or add false alarms.
"""
from iot_pipeline.replay import replay


def test_detection_quality_on_simulated_fleet():
    result = replay(devices=20, minutes=15, seed=11, fault_rate=0.001)
    per = result["per_kind"].set_index("kind")
    assert (per["episodes"] > 0).all()
    for kind in ("spike", "drift", "stuck", "dropout"):
        assert per.loc[kind, "recall"] >= 0.85, per
    assert result["precision"] >= 0.90  # small sample: one alert moves this by >1 point
