import pytest

from iot_pipeline.checks import (
    CheckRules,
    CompletenessCheck,
    Debouncer,
    SiteRollup,
    StreamChecks,
    parse_interval,
)


def test_parse_interval():
    assert parse_interval("5 seconds") == 5_000
    assert parse_interval("1 minute") == 60_000
    assert parse_interval("500 milliseconds") == 500
    with pytest.raises(ValueError):
        parse_interval("soon")


def test_debouncer_needs_runs_and_reports_changes_only():
    d = Debouncer(3, 2)
    assert [d.update("q", True) for _ in range(4)] == [None, None, "firing", None]
    # one good observation in the middle of a bad run does not resolve
    assert d.update("q", False) is None
    assert d.update("q", True) is None
    assert [d.update("q", False) for _ in range(3)] == [None, "resolved", None]


def test_trigger_load_fires_after_three_slow_batches_and_resolves():
    h = StreamChecks(CheckRules(), {"anomalies": 5_000})
    loads, alerts = [], []
    for ms in (6_000, 7_000, 8_000, 2_000, 2_000, 2_000):
        ratio, a = h.batch("anomalies", ms, 0)
        loads.append(ratio)
        alerts += a
    assert loads[0] == pytest.approx(1.2)
    assert [(a.check, a.state) for a in alerts] == [("query_lagging", "firing"), ("query_lagging", "resolved")]
    assert h.batch("unknown", 9_000, 0) == (None, [])


def test_clock_offset_per_device():
    h = StreamChecks(CheckRules(), {})
    assert h.ingest(0.0, {"dev-1": 40_000.0}, 0) == []  # needs two batches
    fired = h.ingest(0.0, {"dev-1": 40_000.0}, 1)
    assert [(a.check, a.subject, a.state) for a in fired] == [("clock_offset", "dev-1", "firing")]
    assert "behind" in fired[0].message
    h.ingest(0.0, {}, 2)
    resolved = h.ingest(0.0, {}, 3)
    assert [(a.subject, a.state) for a in resolved] == [("dev-1", "resolved")]


def test_late_share():
    h = StreamChecks(CheckRules(), {})
    states = [a.state for share in (0.2, 0.2, 0.01, 0.01) for a in h.ingest(share, {}, 0)]
    assert states == ["firing", "resolved"]


def test_completeness_one_alert_per_episode():
    c = CompletenessCheck(CheckRules())
    rows = [("site-1", 0, 0.97), ("site-1", 60_000, 0.10), ("site-1", 120_000, 0.40),
            ("site-1", 180_000, 0.99), ("site-2", 60_000, 0.95)]
    alerts = c.minutes(reversed(rows))
    assert [(a.subject, a.state, a.ts_ms) for a in alerts] == [("site-1", "firing", 60_000),
                                                                ("site-1", "resolved", 180_000)]


def _site_with(esc, n=25):
    esc.devices_seen({"site-1": n}, 0)


def test_site_outage_fires_once_and_foldes_the_rest():
    esc = SiteRollup(CheckRules())  # needs max(5, 30% of 25) = 8 devices
    _site_with(esc)
    fired, folded = esc.offline([("site-1", f"d{i}", 1_000) for i in range(4)], 10_000)
    assert fired == [] and folded == set()
    fired, folded = esc.offline([("site-1", f"d{i}", 1_000) for i in range(4, 9)], 15_000)
    assert [(a.check, a.subject, a.state, a.value) for a in fired] == [("site_outage", "site-1", "firing", 9.0)]
    assert folded == {f"d{i}" for i in range(4, 9)}
    fired, folded = esc.offline([("site-1", f"d{i}", 1_000) for i in range(9, 25)], 20_000)
    assert fired == [] and len(folded) == 16
    assert esc.devices_seen({"site-1": 10}, 30_000) == []  # not back yet
    back = esc.devices_seen({"site-1": 24}, 40_000)
    assert [(a.subject, a.state) for a in back] == [("site-1", "resolved")]


def test_scattered_dropouts_are_not_rolled_up():
    esc = SiteRollup(CheckRules())
    _site_with(esc)
    for i in range(10):  # one device a minute
        fired, folded = esc.offline([("site-1", f"d{i}", 0)], i * 61_000)
        assert fired == [] and folded == set()


def test_other_sites_are_independent():
    esc = SiteRollup(CheckRules())
    esc.devices_seen({"site-1": 25, "site-2": 25}, 0)
    fired, folded = esc.offline(
        [("site-1", f"a{i}", 0) for i in range(8)] + [("site-2", "b0", 0)], 1_000
    )
    assert [a.subject for a in fired] == ["site-1"]
    assert "b0" not in folded


def test_removed_devices_age_out_of_a_sites_size():
    rules = CheckRules()
    esc = SiteRollup(rules)
    esc.devices_seen({"site-1": 125}, 0)
    esc.offline([("site-1", f"d{i}", 0) for i in range(100)], 1_000)  # 100 devices removed for good
    later = rules.site_known_window_ms + 60_000
    changes = []
    for t in range(5_000, later, 5_000):
        changes += esc.devices_seen({"site-1": 25}, t)
    assert [(a.subject, a.state) for a in changes] == [("site-1", "resolved")]
    assert esc.sites["site-1"].known == 25
