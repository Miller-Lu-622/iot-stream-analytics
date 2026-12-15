import pytest

pyspark = pytest.importorskip("pyspark")  # runs where Spark is installed (the batch image)


def test_site_size_uses_only_past_minutes():
    from pyspark.sql import SparkSession

    from iot_pipeline.batch_job import site_minute_report

    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    m = 60_000
    rows = []
    for minute in range(12):
        devices = 4 if minute < 10 else 10  # six devices join at minute 10
        if minute == 6:
            devices = 1  # three devices down for minute 6
        for d in range(devices):
            for i in range(300):  # 5 Hz
                ts = minute * m + i * 200
                rows.append(("s1", f"d{d}", ts, i, "", ts))
    df = spark.createDataFrame(rows, "site string, device_id string, ts long, seq long, fault string, kafka_ms long")
    for metric in ("temperature", "humidity", "vibration", "power"):
        df = df.withColumn(metric, df.ts * 0.0)
    df = df.withColumn("kafka_ts", pyspark.sql.functions.expr("timestamp_millis(kafka_ms)"))
    out = {r.minute_ms // m: r for r in site_minute_report(df, 5 * m, 12 * m).collect()}
    assert sorted(out) == list(range(5, 12))  # earlier minutes only feed the site size
    assert out[5].completeness == pytest.approx(1.0)
    assert out[6].known_devices == 4 and out[6].completeness == pytest.approx(0.25)
    assert out[9].completeness == pytest.approx(1.0)  # later growth doesn't count against it
    assert out[10].known_devices == 10 and out[10].completeness == pytest.approx(1.0)
