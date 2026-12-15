from collections import Counter

from iot_pipeline import METRICS
from iot_pipeline.devices import Device, FaultConfig, build_fleet


def run(device, seconds, hz=5, start_ms=1_700_000_000_000):
    step = int(1000 / hz)
    out = []
    for i in range(int(seconds * hz)):
        out.append(device.reading(start_ms + i * step))
    return out


def test_fleet_is_reproducible_and_mixed():
    a = build_fleet(30, 4, seed=3)
    b = build_fleet(30, 4, seed=3)
    assert [d.reading(0) for d in a] == [d.reading(0) for d in b]
    assert {d.device_type for d in a} == {"hvac", "pump", "freezer"}
    assert len({d.site for d in a}) == 4


def test_reading_shape():
    r = build_fleet(1, 1)[0].reading(1_700_000_000_000)
    assert set(r) == {"device_id", "site", "device_type", "ts", "seq", "fault", "fault_id", *METRICS}
    assert r["fault"] == "" and r["fault_id"] == -1


def test_every_fault_kind_appears_and_is_labelled():
    import random
    device = Device("d", "s", "pump", random.Random(1), FaultConfig(rate=0.01))
    readings = [r for r in run(device, 4000) if r is not None]
    kinds = Counter(r["fault"] for r in readings if r["fault"])
    assert set(kinds) == {"spike", "drift", "stuck", "dropout"}
    assert all(r["fault_id"] > 0 for r in readings if r["fault"])


def test_dropout_is_silent_then_labelled_on_return():
    import random
    device = Device("d", "s", "hvac", random.Random(2), FaultConfig(rate=1.0, weights=(0, 0, 0, 1)))
    out = run(device, 120)
    assert out[0] is None
    first_back = next(r for r in out if r is not None)
    assert first_back["fault"] == "dropout"
    silent = out.index(first_back)
    assert 45 * 5 <= silent <= 91 * 5


def test_stuck_repeats_value():
    import random
    device = Device("d", "s", "freezer", random.Random(3), FaultConfig(rate=1.0, weights=(0, 0, 1, 0)))
    out = run(device, 10)
    stuck = [r for r in out if r["fault"] == "stuck"]
    fault_id = stuck[0]["fault_id"]
    episode = [r for r in stuck if r["fault_id"] == fault_id]
    metric = next(m for m in METRICS if len({r[m] for r in episode}) == 1)
    assert len(episode) >= 40 and metric


def test_site_outage_silences_one_site_and_labels_each_device():
    from iot_pipeline.devices import SiteOutages

    fleet = build_fleet(16, 4, seed=1, faults=FaultConfig(rate=0.0))
    outages = SiteOutages(fleet, every_minutes=1e-9, seconds=(60, 60))  # starts on the first tick
    site = outages.tick(0, 200)
    assert site is not None
    assert outages.tick(200, 200) != site  # a site that is down is not picked again
    down = [d for d in fleet if d.site == site]
    assert all(d.reading(30_000) is None for d in down)
    back = [d.reading(60_000) for d in down]
    assert {r["fault"] for r in back} == {"outage"}
    assert len({r["fault_id"] for r in back}) == len(down)  # one episode per device
    assert len({r["ts"] for r in back}) == 1  # all came back together


def test_clock_offset_shifts_timestamps_only():
    device = build_fleet(1, 1, faults=FaultConfig(rate=0.0))[0]
    device.clock_offset_ms = -40_000
    assert device.reading(100_000)["ts"] == 60_000


def test_site_event_moves_one_metric_at_every_device_of_a_site_and_is_labelled():
    from iot_pipeline import SITE_EVENT
    from iot_pipeline.devices import FaultConfig, SiteEvents, build_fleet

    fleet = build_fleet(16, 2, faults=FaultConfig(rate=0), quirks=False)
    events = SiteEvents(fleet, every_minutes=0.001, sigma=4.0, ramp_s=10, hold_s=10, seed=1)
    started = events.tick(0, 1000)
    assert started is not None
    site, metric, sigma = started
    at_site = [d for d in fleet if d.site == site]
    elsewhere = [d for d in fleet if d.site != site]
    assert all(d.site_shift is not None for d in at_site) and all(d.site_shift is None for d in elsewhere)
    again = events.tick(1, 1000)
    assert again is None or again[0] != site  # one event per site at a time
    r = at_site[0].reading(15_000)  # holding at full shift
    assert r["fault"] == SITE_EVENT and r["fault_id"] == at_site[0].site_shift.fault_id
    assert at_site[0].reading(40_000)["fault"] == ""  # over (2 x 10 s ramps + 10 s hold)
    assert at_site[0].site_shift is None
