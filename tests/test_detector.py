import random

from iot_pipeline.detector import DetectorParams, DeviceDetector


def feed(det, metric, values):
    found = []
    for v in values:
        found.extend(det.observe(metric, v))
    return found


def noise(n, mean=20.0, std=0.2, seed=1):
    rng = random.Random(seed)
    return [round(rng.gauss(mean, std), 4) for _ in range(n)]


def test_clean_signal_raises_nothing():
    det = DeviceDetector()
    assert feed(det, "temperature", noise(5000)) == []


def test_no_alerts_during_warmup():
    det = DeviceDetector(DetectorParams(warmup=100))
    values = noise(99) + [100.0]
    assert feed(det, "temperature", values) == []


def test_spike_is_flagged_once():
    det = DeviceDetector()
    feed(det, "temperature", noise(300))
    found = det.observe("temperature", 25.0)
    assert [f.kind for f in found] == ["zscore"]
    assert found[0].score > 5
    assert feed(det, "temperature", noise(300, seed=2)) == []


def test_spike_does_not_shift_baseline():
    det = DeviceDetector()
    feed(det, "temperature", noise(300))
    stats = det.stats["temperature"]
    before = (stats.fast, stats.slow, stats.var)
    det.observe("temperature", 1000.0)
    assert (stats.fast, stats.slow, stats.var) == before


def test_drift_is_flagged_once_and_no_alarms_after():
    det = DeviceDetector()
    feed(det, "power", noise(300, mean=3.0, std=0.08))
    rng = random.Random(9)
    drift = [3.0 + 0.08 * 12 * (i + 1) / 200 + rng.gauss(0, 0.08) for i in range(200)]
    flagged = feed(det, "power", drift)
    assert [f.kind for f in flagged] == ["drift"]
    # back to normal: the frozen long-run level means no false alarms afterwards
    assert feed(det, "power", noise(1000, mean=3.0, std=0.08, seed=3)) == []


def test_daily_cycle_is_not_drift():
    import math
    det = DeviceDetector()
    rng = random.Random(4)
    # hvac temperature: 2.0 amplitude, 0.15 noise, one-hour cycle at 5 Hz
    values = [21 + 2.0 * math.sin(2 * math.pi * i / 18000) + rng.gauss(0, 0.15) for i in range(36000)]
    assert feed(det, "temperature", values) == []


def test_level_shift_alerts_once_then_settles():
    det = DeviceDetector(DetectorParams(relearn_after=100))
    feed(det, "humidity", noise(300, mean=45.0, std=0.5))
    flagged = feed(det, "humidity", noise(1000, mean=60.0, std=0.5, seed=4))
    assert [f.kind for f in flagged] == ["zscore", "drift"]


def test_baseline_learnt_during_a_fault_recovers_quietly():
    det = DeviceDetector()
    feed(det, "humidity", noise(150, mean=51.0, std=0.5))  # started mid-drift
    flagged = feed(det, "humidity", noise(2000, mean=45.0, std=0.5, seed=6))
    assert len(flagged) <= 2


def test_stuck_sensor():
    det = DeviceDetector(DetectorParams(stuck_after=25))
    feed(det, "vibration", noise(200, mean=0.8, std=0.05))
    found = feed(det, "vibration", [0.8123] * 60)
    assert [f.kind for f in found] == ["stuck"]
    # stuck values must not collapse the variance and cause false alarms later
    assert feed(det, "vibration", noise(300, mean=0.8, std=0.05, seed=5)) == []


def test_state_round_trip():
    det = DeviceDetector()
    det.site, det.device_type, det.last_seen_ms = "site-01", "pump", 123
    feed(det, "temperature", noise(100))
    copy = DeviceDetector.from_json(det.to_json())
    assert copy.to_json() == det.to_json()
    assert copy.observe("temperature", 40.0) == det.observe("temperature", 40.0)


def test_nan_and_none_are_ignored():
    det = DeviceDetector()
    assert det.observe("temperature", None) == []
    assert det.observe("temperature", float("nan")) == []
    assert "temperature" not in det.stats or det.stats["temperature"].n == 0


def test_after_a_gap_the_new_level_is_taken_without_alerts():
    det = DeviceDetector()
    feed(det, "temperature", noise(300, mean=21.0, std=0.15))
    det.after_gap()
    # the daily cycle moved the level by ~6 noise std while the device was silent
    assert feed(det, "temperature", noise(300, mean=21.9, std=0.15, seed=9)) == []
    # and it still catches a spike afterwards
    assert [f.kind for f in feed(det, "temperature", [24.0])] == ["zscore"]
