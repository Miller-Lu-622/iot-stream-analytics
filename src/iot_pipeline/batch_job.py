"""Per-minute batch job over the raw readings in the Iceberg lake on HDFS.

The stream job appends every reading to ``lake.iot.readings`` (``lake.py``).
Once a minute this job checks which minutes are complete (see
``schedule.py``), reads them with an event-time filter (Iceberg prunes the
hour partitions), and writes a report per site and minute:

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

Reports are merged into ``lake.iot.site_minute`` and rolled up into
``lake.iot.site_hour`` (``MERGE INTO``, so re-running a minute is safe), and
written to InfluxDB (``batch_site_minute``), where Grafana sets them next to
the stream job's own counts. The last minute done is kept in a small state
file on HDFS, so the job resumes where it stopped. Every
``LAKE_UPKEEP_MINUTES`` it also compacts, expires and trims the lake
(``lake.maintain``), and every ``LEARN_EVERY_MINUTES`` it learns detector
parameters per device type and metric from the last ``LEARN_HISTORY_MINUTES``
of readings (``tuning.py``) into ``lake.iot.detector_params``, which the
stream job picks up.

    spark-submit run_batch.py
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from iot_pipeline import METRICS, lake, tuning
from iot_pipeline.checks import CompletenessCheck
from iot_pipeline.config import StreamConfig
from iot_pipeline.influx import InfluxSink
from iot_pipeline.lineproto import to_line
from iot_pipeline.schedule import MINUTE_MS, minutes_to_process

log = logging.getLogger("batch_job")

STATE_PATH = os.environ.get("STATE_PATH", "hdfs://namenode:8020/iot/state/batch_last_minute")
LAG_MS = int(float(os.environ.get("BATCH_LAG_SECONDS", "120")) * 1000)
EVERY_S = float(os.environ.get("BATCH_EVERY_SECONDS", "60"))
EXPECTED_HZ = float(os.environ.get("EXPECTED_HZ", os.environ.get("RATE_HZ", "5")))
MAX_MINUTES = int(os.environ.get("BATCH_MAX_MINUTES", "60"))
KNOWN_WINDOW_MS = 10 * MINUTE_MS  # how far back a site's device count looks
UPKEEP_MINUTES = float(os.environ.get("LAKE_UPKEEP_MINUTES", "10"))
RETENTION_HOURS = float(os.environ.get("LAKE_RETENTION_HOURS", "6"))
KEEP_SNAPSHOTS_MINUTES = float(os.environ.get("LAKE_KEEP_SNAPSHOTS_MINUTES", "30"))
LEARN_EVERY_MINUTES = float(os.environ.get("LEARN_EVERY_MINUTES", "15"))
LEARN_HISTORY_MINUTES = int(os.environ.get("LEARN_HISTORY_MINUTES", "15"))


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


def read_window(spark: SparkSession, first_ms: int, end_ms: int) -> DataFrame:
    """Raw readings with event time in [first_ms, end_ms). Iceberg turns the
    filter into the hour partitions to read."""
    return spark.table(lake.READINGS).where(
        (F.col("event_time") >= F.expr(f"timestamp_millis({first_ms})"))
        & (F.col("event_time") < F.expr(f"timestamp_millis({end_ms})"))
    )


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
    state = hdfs.read_text(STATE_PATH)
    last_done = int(state) if state else None
    now_ms = int(time.time() * 1000)
    earliest = None
    if last_done is None:
        row = spark.table(lake.READINGS).agg(F.min("ts").alias("t")).first()
        earliest = row.t if row else None
        if earliest is None:
            log.info("no readings in %s yet", lake.READINGS)
            return 0
    minutes = minutes_to_process(last_done, now_ms, lag_ms=LAG_MS, max_minutes=MAX_MINUTES, earliest_ms=earliest)
    if not minutes:
        return 0

    started = time.time()
    first, end = minutes[0], minutes[-1] + MINUTE_MS
    hours = read_window(spark, first - KNOWN_WINDOW_MS, end).persist()
    try:
        report = site_minute_report(hours, first, end).persist()
        rows = report.collect()
        report.createOrReplaceTempView("site_minute_batch")
        lake.merge_site_minute(spark, "site_minute_batch")
        lake.merge_site_hour(spark, first, end)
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


def learn_params(spark: SparkSession, now_ms: int) -> list[str]:
    """Learn detector parameters from recent readings and overwrite the parameter table.
    Returns InfluxDB lines describing what was learnt (none if there is too little history)."""
    started = time.time()
    first = spark.table(lake.READINGS).agg(F.min("ts").alias("t")).first().t
    lo = now_ms - LEARN_HISTORY_MINUTES * MINUTE_MS
    if first is None or first > lo:
        log.info("learning detector parameters: under %d minutes of history yet", LEARN_HISTORY_MINUTES)
        return []
    stats = (
        read_window(spark, lo, now_ms)
        .select("device_id", "device_type", "ts", *METRICS)
        .groupBy("device_id")
        .applyInPandas(tuning.device_stats, tuning.DEVICE_STATS_SCHEMA)
        .toPandas()
    )
    learned = tuning.combine(stats)
    if learned.empty:
        return []
    learned["learnt_at"] = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).replace(tzinfo=None)
    learned["history_minutes"] = LEARN_HISTORY_MINUTES
    spark.createDataFrame(learned).createOrReplaceTempView("learnt_params")
    cols = ", ".join(c for c in spark.table(lake.DETECTOR_PARAMS).columns)
    spark.sql(f"INSERT OVERWRITE {lake.DETECTOR_PARAMS} SELECT {cols} FROM learnt_params")
    took_ms = int((time.time() - started) * 1000)
    log.info("learnt detector parameters from %d readings in %d ms:\n%s", int(learned["readings"].sum()), took_ms,
             learned[["device_type", "metric", "threshold", "stuck_after", "min_std"]].to_string(index=False))
    lines = [
        to_line("detector_params", {"device_type": r.device_type, "metric": r.metric},
                {"threshold": float(r.threshold), "stuck_after": int(r.stuck_after), "min_std": float(r.min_std),
                 "z_quantile": float(r.z_quantile), "run_quantile": float(r.run_quantile),
                 "noise_scale": float(r.noise_scale), "resolution": float(r.resolution)}, now_ms)
        for r in learned.itertuples()
    ]
    lines.append(to_line("learn_runs", {}, {"duration_ms": took_ms, "readings": int(learned["readings"].sum())},
                         now_ms))
    return lines


def lake_lines(spark: SparkSession, now_ms: int, upkeep: lake.Upkeep | None) -> list[str]:
    lines = []
    for table in lake.ALL_TABLES:
        st = lake.table_state(spark, table)
        lines.append(to_line("lake_tables", {"table": table.rsplit(".", 1)[1]},
                             {"data_files": st.data_files, "data_bytes": st.data_bytes, "snapshots": st.snapshots},
                             now_ms))
    if upkeep is not None:
        lines.append(to_line("lake_upkeep", {}, {
            "files_before": upkeep.files_before, "files_after": upkeep.files_after,
            "rewritten_files": upkeep.rewritten_files, "added_files": upkeep.added_files,
            "snapshots_before": upkeep.snapshots_before, "snapshots_after": upkeep.snapshots_after,
            "duration_ms": upkeep.duration_ms,
        }, now_ms))
    return lines


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = StreamConfig()
    spark = (
        SparkSession.builder.appName("iot-batch-minute")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    lake.create_tables(spark)
    hdfs = Hdfs(spark)
    sink = InfluxSink(cfg.influx_url, cfg.influx_token, cfg.influx_org, cfg.influx_bucket)
    check = CompletenessCheck(cfg.check_rules())
    log.info("reading %s every %.0fs (lag %ds); lake upkeep every %.0f min",
             lake.READINGS, EVERY_S, LAG_MS // 1000, UPKEEP_MINUTES)
    last_upkeep = last_learn = time.time()
    while True:
        tick = time.time()
        try:
            run_once(spark, hdfs, sink, check)
            upkeep = None
            if time.time() - last_upkeep >= UPKEEP_MINUTES * 60:
                last_upkeep = time.time()
                upkeep = lake.maintain(spark, int(time.time() * 1000), RETENTION_HOURS, KEEP_SNAPSHOTS_MINUTES)
                log.info("lake upkeep: %s", upkeep)
            if time.time() - last_learn >= LEARN_EVERY_MINUTES * 60:
                last_learn = time.time()
                sink.write(learn_params(spark, int(time.time() * 1000)))
            sink.write(lake_lines(spark, int(time.time() * 1000), upkeep))
        except Exception:
            log.exception("batch run failed; will retry next minute")
        time.sleep(max(1.0, EVERY_S - (time.time() - tick)))


if __name__ == "__main__":
    main()
