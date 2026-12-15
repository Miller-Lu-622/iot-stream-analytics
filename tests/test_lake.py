import time

import pytest

pytest.importorskip("pyspark")  # runs in the Spark image (make test-spark)

from iot_pipeline import METRICS, lake  # noqa: E402

HOUR = 3_600_000
# Hours relative to now: snapshot expiry goes by the real commit time of each snapshot.
NOW = int(time.time() * 1000)
T0 = NOW // HOUR * HOUR - 3 * HOUR  # an hour boundary, three hours back


def reading_rows(start_ms, n, site="s1"):
    rows = []
    for i in range(n):
        ts = start_ms + i * 1000
        rows.append((f"d{i % 3}", site, "pump", ts, i, *(1.0 for _ in METRICS), "", -1, "kafka", None,
                     ts, 0, i, ts))
    return rows


def append(spark, rows):
    cols = (["device_id", "site", "device_type", "ts", "seq", *METRICS, "fault", "fault_id", "source",
             "uploaded_ms", "kafka_ms", "kafka_partition", "kafka_offset", "event_ms"])
    types = {"device_id": "string", "site": "string", "device_type": "string", "fault": "string", "source": "string",
             "kafka_partition": "int", **{m: "double" for m in METRICS}}
    df = spark.createDataFrame(rows, ", ".join(f"{c} {types.get(c, 'long')}" for c in cols))
    df = (df.selectExpr(*[c for c in cols if c not in ("kafka_ms", "event_ms")],
                        "timestamp_millis(kafka_ms) AS kafka_ts", "timestamp_millis(event_ms) AS event_time")
          .selectExpr("device_id", "site", "device_type", "ts", "seq", *METRICS, "fault", "fault_id", "source",
                      "CAST(uploaded_ms AS BIGINT) AS uploaded_ms", "kafka_ts",
                      "CAST(kafka_partition AS INT) AS kafka_partition", "kafka_offset", "event_time"))
    df.writeTo(lake.READINGS).append()


def test_compaction_retention_and_snapshots(spark):
    lake.create_tables(spark)
    for k in range(6):  # six small commits in a closed hour, like a stream would make
        append(spark, reading_rows(T0 + k * 60_000, 20))
    append(spark, reading_rows(T0 - 10 * HOUR, 5))  # old data, past retention
    before = lake.table_state(spark, lake.READINGS)
    assert before.data_files >= 7 and before.snapshots == 7

    up = lake.maintain(spark, now_ms=int(time.time() * 1000) + 60_000, retention_hours=6, keep_snapshots_minutes=0)
    assert up.rewritten_files >= 6 and up.added_files == 1
    assert up.files_after < up.files_before
    assert spark.table(lake.READINGS).count() == 120  # the old rows are gone, the rest kept
    assert lake.table_state(spark, lake.READINGS).snapshots <= 5


def test_minute_merge_is_idempotent_and_rolls_up(spark):
    lake.create_tables(spark)
    cols = lake.SITE_MINUTE_COLUMNS
    def row(minute, readings, completeness):
        values = {c: 0 for c in cols}
        values.update(site="s1", minute_ms=T0 + minute * 60_000, readings=readings, devices=3, known_devices=3,
                      expected_readings=900.0, completeness=completeness)
        for m in METRICS:
            values[f"{m}_avg"] = 1.0
        return tuple(values[c] for c in cols)
    def kind(c):
        if c == "site":
            return "string"
        return "double" if c in ("completeness", "expected_readings") or c.endswith("_avg") else "long"
    schema = ", ".join(f"{c} {kind(c)}" for c in cols)

    first = spark.createDataFrame([row(0, 900, 1.0), row(1, 450, 0.5)], schema)
    first.createOrReplaceTempView("batch_rows")
    lake.merge_site_minute(spark, "batch_rows")
    lake.merge_site_minute(spark, "batch_rows")  # re-running a minute changes nothing
    assert spark.table(lake.SITE_MINUTE).count() == 2

    spark.createDataFrame([row(1, 900, 1.0)], schema).createOrReplaceTempView("batch_rows")
    lake.merge_site_minute(spark, "batch_rows")  # a late re-run with complete data updates in place
    lake.merge_site_hour(spark, T0, T0 + 2 * 60_000)
    hour = spark.table(lake.SITE_HOUR).collect()
    assert len(hour) == 1
    assert hour[0].minutes == 2 and hour[0].readings == 1800 and hour[0].completeness_min == 1.0


def test_params_pivot_gives_one_row_per_device_type(spark):
    import pandas as pd

    from iot_pipeline.stateful import PARAM_INPUT_COLUMNS

    lake.create_tables(spark)
    rows = [{"device_type": t, "metric": m, "devices": 3, "readings": 100, "noise_scale": 0.1, "resolution": 0.01,
             "z_quantile": 4.0, "run_quantile": 1.0, "threshold": 5.0 + i, "stuck_after": 25 + i, "min_std": 0.05,
             "history_minutes": 15}
            for t in ("pump", "freezer") for i, m in enumerate(METRICS)]
    df = spark.createDataFrame(pd.DataFrame(rows)).selectExpr("*", "current_timestamp() AS learnt_at")
    df.createOrReplaceTempView("learnt")
    cols = ", ".join(spark.table(lake.DETECTOR_PARAMS).columns)
    spark.sql(f"INSERT OVERWRITE {lake.DETECTOR_PARAMS} SELECT {cols} FROM learnt")
    wide = {r.device_type: r for r in spark.sql(lake.params_by_type_sql()).collect()}
    assert set(wide) == {"pump", "freezer"}
    assert set(PARAM_INPUT_COLUMNS) <= set(wide["pump"].asDict())
    assert wide["pump"][f"threshold_{METRICS[1]}"] == 6.0 and wide["pump"][f"stuck_after_{METRICS[2]}"] == 27
