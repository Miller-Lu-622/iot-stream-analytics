from iot_pipeline.schedule import MINUTE_MS, latest_ready_minute, minutes_to_process

T = 1_800_000_000_000  # a whole minute


def test_ready_minute_respects_lag():
    # At T + 2:30 with a 2 min lag, the minute [T-1min, T) ended 2:30 ago and is ready;
    # [T, T+1min) ended 1:30 ago and is not.
    assert latest_ready_minute(T + 150_000, 120_000) == T - MINUTE_MS


def test_next_minutes_after_state():
    got = minutes_to_process(T - 3 * MINUTE_MS, T + 150_000)
    assert got == [T - 2 * MINUTE_MS, T - MINUTE_MS]


def test_nothing_new():
    assert minutes_to_process(T - MINUTE_MS, T + 150_000) == []


def test_first_run_starts_at_earliest_data():
    got = minutes_to_process(None, T + 150_000, earliest_ms=T - 3 * MINUTE_MS + 5_000)
    assert got == [T - 3 * MINUTE_MS, T - 2 * MINUTE_MS, T - MINUTE_MS]


def test_first_run_without_data_takes_latest_only():
    assert minutes_to_process(None, T + 150_000) == [T - MINUTE_MS]


def test_catch_up_is_bounded_and_in_order():
    got = minutes_to_process(T - 500 * MINUTE_MS, T + 150_000, max_minutes=60)
    assert len(got) == 60
    assert got[0] == T - 499 * MINUTE_MS
    assert got == sorted(got)


def test_first_run_with_old_data_keeps_the_newest_window():
    got = minutes_to_process(None, T + 150_000, earliest_ms=T - 500 * MINUTE_MS, max_minutes=10)
    assert got[-1] == T - MINUTE_MS and len(got) == 10
