"""The applyInPandasWithState function, driven with a fake GroupState."""
import random

import pandas as pd

from iot_pipeline import METRICS
from iot_pipeline.detector import DetectorParams
from iot_pipeline.stateful import ANOMALY_COLUMNS, make_detect_fn


class FakeState:
    def __init__(self):
        self.value = None
        self.timeout = None
        self.hasTimedOut = False

    @property
    def exists(self):
        return self.value is not None

    @property
    def get(self):
        return self.value

    def update(self, value):
        self.value = value

    def setTimeoutDuration(self, ms):
        self.timeout = ms


def readings(n, start_ms=0, fault_at=None, seed=0):
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        row = {"device_id": "d1", "site": "s1", "device_type": "pump", "ts": start_ms + i * 200,
               "fault": "", "fault_id": -1}
        row.update({m: rng.gauss(10.0, 0.2) for m in METRICS})
        if fault_at is not None and i == fault_at:
            row["temperature"] = 30.0
            row["fault"], row["fault_id"] = "spike", 42
        rows.append(row)
    return pd.DataFrame(rows)


def call(fn, state, frames):
    out = list(fn(("d1",), iter(frames), state))
    assert len(out) == 1
    assert list(out[0].columns) == ANOMALY_COLUMNS
    return out[0]


def test_detects_spike_across_batches_and_keeps_state():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000)
    state = FakeState()
    assert call(fn, state, [readings(100)]).empty
    assert state.timeout == 30_000
    found = call(fn, state, [readings(50, start_ms=20_000, fault_at=10, seed=1)])
    assert len(found) == 1
    row = found.iloc[0]
    assert (row.kind, row.metric, row.fault, row.fault_id) == ("zscore", "temperature", "spike", 42)
    assert row.event_ms == 20_000 + 10 * 200


def test_sorts_out_of_order_rows():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000)
    state = FakeState()
    batch = readings(100).sample(frac=1.0, random_state=3)
    call(fn, state, [batch.iloc[:40], batch.iloc[40:]])
    from iot_pipeline.detector import DeviceDetector
    assert DeviceDetector.from_json(state.value[0]).last_seen_ms == 99 * 200


def test_late_rows_in_a_later_batch_are_skipped():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000)
    state = FakeState()
    call(fn, state, [readings(150)])
    late = readings(1, start_ms=100 * 200)
    late.loc[0, "temperature"] = 99.0  # would be a spike if it were processed
    assert call(fn, state, [late]).empty


def test_timeout_raises_offline_once():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000)
    state = FakeState()
    call(fn, state, [readings(60)])
    state.hasTimedOut = True
    first = call(fn, state, [])
    assert list(first.kind) == ["offline"]
    assert first.iloc[0].event_ms == 59 * 200
    assert call(fn, state, []).empty  # still offline: no repeat alert
    state.hasTimedOut = False
    call(fn, state, [readings(5, start_ms=100_000)])
    state.hasTimedOut = True
    assert list(call(fn, state, []).kind) == ["offline"]  # back online, then quiet again


def test_file_devices_get_the_longer_quiet_limit():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000, file_offline_after_ms=180_000)
    kafka_state, file_state = FakeState(), FakeState()
    call(fn, kafka_state, [readings(20)])
    assert kafka_state.timeout == 30_000
    from_files = readings(20).assign(source="file")
    call(fn, file_state, [from_files])
    assert file_state.timeout == 180_000
    file_state.hasTimedOut = True
    offline = call(fn, file_state, [])
    assert list(offline["kind"]) == ["offline"] and list(offline["source"]) == ["file"]
    assert offline.iloc[0]["score"] == 180.0


def test_file_device_silence_is_reported_after_the_fact():
    fn = make_detect_fn(DetectorParams(), offline_after_ms=30_000, file_offline_after_ms=180_000)
    before = readings(50).assign(source="file")  # up to 9.8 s
    after = readings(50, start_ms=70_000, seed=2).assign(source="file")  # 60 s of silence
    state = FakeState()
    call(fn, state, [before])
    found = call(fn, state, [after])
    offline = found[found["kind"] == "offline"]
    assert list(offline["event_ms"]) == [9_800] and list(offline["source"]) == ["file"]
    # the same gap on Kafka is left to the processing-time timeout
    state = FakeState()
    call(fn, state, [readings(50)])
    assert (call(fn, state, [readings(50, start_ms=70_000, seed=2)])["kind"] != "offline").all()
