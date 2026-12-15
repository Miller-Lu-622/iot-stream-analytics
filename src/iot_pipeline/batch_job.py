"""Per-minute batch job over the raw readings archived on HDFS.

The stream job writes every reading to ``RAW_PATH`` as Parquet, partitioned by
event date and hour. Once a minute this job checks which minutes are complete
(see ``schedule.py``), reads only the partitions that hold them, and writes a
report per site and minute:

* readings, devices, metric averages, labelled faulty readings;
* completeness: distinct readings received / readings expected from the
  devices known on that site (``EXPECTED_HZ`` per device), where a site's
  devices are the most seen in any minute of the 10 minutes up to that one:
  only the past counts, so devices added later don't make earlier minutes
  look incomplete, and removed devices stop counting after 10 minutes;
* late readings (more than 2 s from event to Kafka; readings from gateway
  files are late by design and not counted) and duplicates.

A site whose completeness drops below ``MIN_COMPLETENESS`` raises a
``low_completeness`` ops alert (and a ``resolved`` one when it recovers).

Reports go to HDFS (``REPORT_PATH``, one partition per minute, overwritten on
re-run, so runs are idempotent) and to InfluxDB (``batch_site_minute``), where
Grafana sets them next to the stream job's own counts. The last minute done is
kept in a small state file on HDFS, so the job resumes where it stopped.

    spark-submit run_batch.py
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from iot_pipeline import METRICS
from iot_pipeline.checks import CompletenessCheck
from iot_pipeline.config import StreamConfig
from iot_pipeline.influx import InfluxSink
from iot_pipeline.lineproto import to_line
from iot_pipeline.schedule import MINUTE_MS, minutes_to_process

log = logging.getLogger("batch_job")

RAW_PATH = os.environ.get("RAW_PATH", "hdfs://namenode:8020/iot/raw/readings")
REPORT_PATH = os.environ.get("REPORT_PATH", "hdfs://namenode:8020/iot/reports/site_minute")
STATE_PATH = os.environ.get("STATE_PATH", "hdfs://namenode:8020/iot/state/batch_last_minute")
LAG_MS = int(float(os.environ.get("BATCH_LAG_SECONDS", "120")) * 1000)
EVERY_S = float(os.environ.get("BATCH_EVERY_SECONDS", "60"))
EXPECTED_HZ = float(os.environ.get("EXPECTED_HZ", os.environ.get("RATE_HZ", "5")))
MAX_MINUTES = int(os.environ.get("BATCH_MAX_MINUTES", "60"))
KNOWN_WINDOW_MS = 10 * MINUTE_MS  # how far back a site's device count looks


class Hdfs:
    """The few file operations the job needs, through Spark's own Hadoop client."""

    def __init__(self, spark: SparkSession):
        jvm = spark.sparkContext._jvm
        self._jvm = jvm
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()

    def _fs(self, path: str):
        p = self._jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(self._conf), p

    def exists(self, path: str) -> bool:
        fs, p = self._fs(path)
        return bool(fs.exists(p))

    def read_text(self, path: str) -> str | None:
        if not self.exists(path):
            return None
        fs, p = self._fs(path)
        stream = fs.open(p)
        try:
            reader = self._jvm.java.io.BufferedReader(self._jvm.java.io.InputStreamReader(stream))
            return reader.readLine()
        finally:
            stream.close()

    def write_text(self, path: str, text: str) -> None:
        fs, p = self._fs(path)
        out = fs.create(p, True)
        try:
            out.write(bytearray(text.encode("utf-8")))
        finally:
            out.close()


def _iso_minute(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H-%M")


def _hour_partitions(first_ms: int, last_ms: int) -> list[tuple[str, int]]:
    parts, t = [], first_ms // 3_600_000 * 3_600_000
    while t <= last_ms:
        d = datetime.fromtimestamp(t / 1000, tz=timezone.utc)
        parts.append((d.strftime("%Y-%m-%d"), d.hour))
        t += 3_600_000
    return parts


def read_hours(spark: SparkSession, first_ms: int, last_ms: int) -> DataFrame:
    """Raw readings in the hour partitions covering [first_ms, last_ms]."""
    hours = _hour_partitions(first_ms, last_ms)
    cond = None
    for date, hour in hours:
        c = (F.col("date") == date) & (F.col("hour") == hour)
        cond = c if cond is None else cond | c
    return spark.read.parquet(RAW_PATH).where(cond)


def site_minute_report(hours: DataFrame, first_ms: int, end_ms: int) -> DataFrame:
    """One row per site and minute in [first_ms, end_ms). ``hours`` must also
    cover the ``KNOWN_WINDOW_MS`` before ``first_ms``."""
    if "source" not in hours.columns:  # archives written before gateway files existed
        hours = hours.withColumn("source", F.lit(None).cast("string"))
    window = (
        hours.where((F.col("ts") >= first_ms - KNOWN_WINDOW_MS) & (F.col("ts") < end_ms))
        .withColumn("minute_ms", (F.col("ts") / MINUTE_MS).cast("long") * MINUTE_MS)
        .withColumn("source", F.coalesce(F.col("source"), F.lit("kafka")))
    )
    direct = F.col("source") == "kafka"
    aggs = [
        F.count(F.lit(1)).alias("readings"),
        F.countDistinct("device_id", "seq").alias("distinct_readings"),
        F.countDistinct("device_id").alias("devices"),
        F.sum(F.when(F.col("fault") != "", 1).otherwise(0)).alias("faulty_readings"),
        F.sum(F.when(direct & (F.expr("unix_millis(kafka_ts)") - F.col("ts") > 2000), 1).otherwise(0))
        .alias("late_readings"),
        F.sum(F.when(direct, 0).otherwise(1)).alias("file_readings"),
    ] + [F.avg(m).alias(f"{m}_avg") for m in METRICS]
    recent = Window.partitionBy("site").orderBy("minute_ms").rangeBetween(-(KNOWN_WINDOW_MS - MINUTE_MS), 0)
    return (
        window.groupBy("site", "minute_ms")
        .agg(*aggs)
        .withColumn("known_devices", F.max("devices").over(recent))
        .where(F.col("minute_ms") >= first_ms)
        .withColumn("expected_readings", F.col("known_devices") * F.lit(EXPECTED_HZ * 60))
        .withColumn("completeness", F.col("distinct_readings") / F.col("expected_readings"))
        .withColumn("duplicates", F.col("readings") - F.col("distinct_readings"))
        .withColumn("minute", F.date_format(F.expr("timestamp_millis(minute_ms)"), "yyyy-MM-dd'T'HH-mm"))
    )


def run_once(spark: SparkSession, hdfs: Hdfs, sink: InfluxSink, check: CompletenessCheck) -> int:
    if not hdfs.exists(RAW_PATH):
        log.info("no raw data yet at %s", RAW_PATH)
        return 0
    state = hdfs.read_text(STATE_PATH)
    last_done = int(state) if state else None
    now_ms = int(time.time() * 1000)
    earliest = None
    if last_done is None:
        row = spark.read.parquet(RAW_PATH).agg(F.min("ts").alias("t")).first()
        earliest = row.t if row else None
    minutes = minutes_to_process(last_done, now_ms, lag_ms=LAG_MS, max_minutes=MAX_MINUTES, earliest_ms=earliest)
    if not minutes:
        return 0

    started = time.time()
    first, end = minutes[0], minutes[-1] + MINUTE_MS
    hours = read_hours(spark, first - KNOWN_WINDOW_MS, end - 1).persist()
    try:
        report = site_minute_report(hours, first, end).persist()
        rows = report.collect()
        (
            report.write.mode("overwrite")
            .partitionBy("minute")
            .parquet(REPORT_PATH)
        )
        lines = []
        for r in rows:
            fields = {
                k: r[k]
                for k in ("readings", "distinct_readings", "devices", "known_devices", "expected_readings",
                          "completeness", "faulty_readings", "late_readings", "file_readings", "duplicates")
            }
            fields.update({f"{m}_avg": r[f"{m}_avg"] for m in METRICS})
            fields = {k: (float(v) if isinstance(v, float) else int(v) if v is not None else None)
                      for k, v in fields.items()}
            lines.append(to_line("batch_site_minute", {"site": r["site"]}, fields, r["minute_ms"]))
        # The very first minute is usually partial (the stream started mid-minute): don't judge it.
        judged = [(r["site"], r["minute_ms"], float(r["completeness"])) for r in rows
                  if r["completeness"] is not None and not (earliest and r["minute_ms"] <= earliest)]
        for a in check.minutes(judged):
            (log.warning if a.state == "firing" else log.info)("%s %s: %s", a.check, a.state, a.message)
            lines.append(to_line("ops_alerts", {"check": a.check, "subject": a.subject, "state": a.state},
                                 {"value": a.value, "threshold": a.threshold, "message": a.message}, a.ts_ms))
        took_ms = int((time.time() - started) * 1000)
        lines.append(
            to_line(
                "batch_runs",
                {},
                {
                    "minutes": len(minutes),
                    "rows": int(sum(r["readings"] for r in rows)),
                    "duration_ms": took_ms,
                    "behind_ms": int(now_ms - end),
                },
                now_ms,
            )
        )
        sink.write(lines)
        report.unpersist()
    finally:
        hours.unpersist()
    hdfs.write_text(STATE_PATH, str(minutes[-1]))
    log.info("processed %d minute(s) %s..%s: %d site rows in %d ms",
             len(minutes), _iso_minute(minutes[0]), _iso_minute(minutes[-1]), len(rows), took_ms)
    return len(minutes)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = StreamConfig()
    spark = (
        SparkSession.builder.appName("iot-batch-minute")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    hdfs = Hdfs(spark)
    sink = InfluxSink(cfg.influx_url, cfg.influx_token, cfg.influx_org, cfg.influx_bucket)
    check = CompletenessCheck(cfg.check_rules())
    log.info("checking %s every %.0fs (lag %ds)", RAW_PATH, EVERY_S, LAG_MS // 1000)
    while True:
        tick = time.time()
        try:
            run_once(spark, hdfs, sink, check)
        except Exception:
            log.exception("batch run failed; will retry next minute")
        time.sleep(max(1.0, EVERY_S - (time.time() - tick)))


if __name__ == "__main__":
    main()
