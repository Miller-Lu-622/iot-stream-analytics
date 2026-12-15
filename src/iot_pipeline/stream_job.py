"""Spark Structured Streaming job.

Three streaming queries read the same Kafka topic:

* ``aggregates``: 10 s event-time windows per device (avg/min/max per metric),
  with a watermark for late readings, upserted into InfluxDB.
* ``anomalies``: per-device stateful detection (``applyInPandasWithState``),
  written to InfluxDB and to the Kafka ``alerts`` topic. Devices that go
  quiet raise an ``offline`` alert through a processing-time timeout.
* ``pipeline``: per micro-batch throughput and event-to-Spark latency, plus the
  simulator's fault labels (ground truth for the detection report).
* ``raw_to_lake`` (when ``LAKE=1``): every reading appended to the Iceberg
  table ``lake.iot.readings`` on HDFS (``lake.py``), for the per-minute batch
  job and ad hoc Spark SQL.

A ``StreamingQueryListener`` writes Spark's own progress metrics (input and
processed rows per second, batch duration, trigger load) for every query.

Checks on the pipeline itself (``checks.py``) run alongside: a query falling
behind its trigger, device clocks that are off, a high share of late readings,
and many devices at one site going offline together, which is rolled up to one
``site_outage`` alert (the per-device ``offline`` alerts that follow are kept
in InfluxDB but not sent to the alerts topic). They are written to InfluxDB as
``ops_alerts``. A driver thread also records executor and worker metrics
(``spark_metrics.py``) and raises ``worker_down`` / ``task_failures``.

    spark-submit run_stream.py
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.state import GroupStateTimeout

from iot_pipeline import METRICS, lake
from iot_pipeline.checks import ClusterChecks, OpsAlert, SiteCorrelation, SiteRollup, StreamChecks
from iot_pipeline.config import StreamConfig
from iot_pipeline.influx import InfluxSink
from iot_pipeline.lineproto import to_line
from iot_pipeline.spark_metrics import MetricsPoller
from iot_pipeline.stateful import ANOMALY_SCHEMA, INPUT_COLUMNS, PARAM_INPUT_COLUMNS, STATE_SCHEMA, make_detect_fn

log = logging.getLogger("stream_job")

READING_SCHEMA = (
    "device_id string, site string, device_type string, ts long, seq long, "
    + ", ".join(f"{m} double" for m in METRICS)
    + ", fault string, fault_id long, source string, uploaded_ms long"
)


def ops_lines(alerts: list[OpsAlert]) -> list[str]:
    for a in alerts:
        (log.warning if a.state == "firing" else log.info)("%s %s %s: %s", a.check, a.state, a.subject, a.message)
    return [
        to_line(
            "ops_alerts",
            {"check": a.check, "subject": a.subject, "state": a.state},
            {"value": float(a.value), "threshold": float(a.threshold), "message": a.message},
            a.ts_ms,
        )
        for a in alerts
    ]


class ProgressToInflux(StreamingQueryListener):
    def __init__(self, sink: InfluxSink, checks: StreamChecks):
        self.sink = sink
        self.checks = checks

    def onQueryStarted(self, event):
        log.info("query started: %s", event.name)

    def onQueryProgress(self, event):
        p = event.progress
        try:
            ts_ms = int(datetime.fromisoformat(p.timestamp.replace("Z", "+00:00")).timestamp() * 1000)
        except ValueError:
            ts_ms = int(time.time() * 1000)
        fields = {
            "input_rows": int(p.numInputRows),
            "input_rps": float(p.inputRowsPerSecond),
            "processed_rps": float(p.processedRowsPerSecond),
            "batch_ms": int(p.durationMs.get("triggerExecution", 0)),
            "batch_id": int(p.batchId),
        }
        if p.stateOperators:
            fields["state_rows"] = int(sum(op.numRowsTotal for op in p.stateOperators))
        try:
            load, alerts = self.checks.batch(p.name, fields["batch_ms"], ts_ms)
            if load is not None:
                fields["trigger_load"] = round(load, 3)
            self.sink.write([to_line("spark_progress", {"query": p.name}, fields, ts_ms)] + ops_lines(alerts))
        except Exception:  # never let monitoring take the job down
            log.exception("could not write progress")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        log.warning("query terminated: %s %s", event.id, event.exception)


def build_readings(spark: SparkSession, cfg: StreamConfig) -> DataFrame:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.input_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
        .load()
    )
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("r"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("r.*", "kafka_ts", "kafka_partition", "kafka_offset")
        .where(F.col("device_id").isNotNull() & F.col("ts").isNotNull())
        .withColumn("source", F.coalesce(F.col("source"), F.lit("kafka")))
        .withColumn("event_time", F.expr("timestamp_millis(ts)"))
    )


def start_files_to_kafka(spark: SparkSession, cfg: StreamConfig):
    """Gateway files from the HDFS landing directory into the readings topic.

    One query reads the files and archives each one once it is committed, so
    everything downstream reads Kafka only. (Several queries reading the same
    directory with ``cleanSource`` would race: the first to finish would move
    files the others have not read yet.)
    """
    files = (
        spark.readStream.schema(READING_SCHEMA)
        .option("maxFilesPerTrigger", 20)
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", cfg.landed_path)
        .json(cfg.landing_path)
        .withColumn("source", F.lit("file"))
        .withColumn("uploaded_ms", F.expr("unix_millis(_metadata.file_modification_time)"))
    )
    return (
        files.select(F.col("device_id").alias("key"), F.to_json(F.struct(*files.columns)).alias("value"))
        .writeStream.queryName("files_to_kafka")
        .format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("topic", cfg.input_topic)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/files_to_kafka")
        .trigger(processingTime=cfg.trigger_files)
        .start()
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = StreamConfig()
    spark = (
        SparkSession.builder.appName("iot-stream-analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", cfg.shuffle_partitions)
        .config("spark.sql.streaming.metricsEnabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sink = InfluxSink(cfg.influx_url, cfg.influx_token, cfg.influx_org, cfg.influx_bucket)
    rules = cfg.check_rules()
    stream_checks = StreamChecks(rules, cfg.trigger_ms())
    sites = SiteRollup(rules)  # driver-side state: shared by the anomalies and pipeline queries
    correlation = SiteCorrelation(rules)  # site events from the devices' level gaps (anomalies query)
    spark.streams.addListener(ProgressToInflux(sink, stream_checks))

    sc = spark.sparkContext
    master_ui = cfg.master_ui or (
        f"http://{sc.master.split('//', 1)[1].split(':')[0]}:8080" if sc.master.startswith("spark://") else None
    )
    MetricsPoller(
        sc.applicationId,
        sc.uiWebUrl or "http://localhost:4040",
        master_ui,
        ClusterChecks(rules),
        lambda lines, alerts: sink.write(lines + ops_lines(alerts)),
        every_s=cfg.metrics_every_s,
    ).start()

    def publish_site_alerts(alerts: list[OpsAlert]) -> None:
        site_alerts = [a for a in alerts if a.check in ("site_outage", "site_event")]
        if not site_alerts:
            return
        (
            spark.createDataFrame(
                [(a.subject.split("/")[0],
                  json.dumps({"kind": a.check, "site": a.subject.split("/")[0], "subject": a.subject,
                              "state": a.state, "event_ms": a.ts_ms, "value": a.value, "message": a.message}))
                 for a in site_alerts],
                "key string, value string",
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
            .option("topic", cfg.alert_topic)
            .save()
        )
    readings = build_readings(spark, cfg)

    # ---- 1. windowed aggregates ------------------------------------------------
    aggs = [F.count(F.lit(1)).alias("readings")]
    for m in METRICS:
        aggs += [F.avg(m).alias(f"{m}_avg"), F.min(m).alias(f"{m}_min"), F.max(m).alias(f"{m}_max")]
    # Gateway readings reach Spark up to ~75 s after their event time, so with gateway
    # files the watermark must cover that or they are dropped as late. In update mode the
    # watermark only decides how long window state is kept, not when results come out, so
    # the Kafka readings' windows are not delayed by it; the price is ~3 minutes of state.
    watermark = cfg.file_watermark if cfg.landing_path else cfg.watermark

    def windowed() -> DataFrame:
        return (
            readings.withWatermark("event_time", watermark)
            .groupBy(F.window("event_time", cfg.window), "site", "device_type", "device_id")
            .agg(*aggs)
            .withColumn("window_ms", F.expr("unix_millis(window.start)"))
            .drop("window")
        )

    def write_aggregates(batch: DataFrame, batch_id: int) -> None:
        lines = []
        for row in batch.toLocalIterator():
            r = row.asDict()
            tags = {k: r.pop(k) for k in ("site", "device_type", "device_id")}
            ts = r.pop("window_ms")
            lines.append(to_line("device_metrics", tags, r, ts))
        sink.write(lines)

    # ---- 2. stateful anomaly detection -----------------------------------------
    detector_input = readings.select(*INPUT_COLUMNS)
    if cfg.lake and cfg.detector_params_mode == "learned":
        # Stream-static join: the static side is read again for every micro-batch, so a new
        # snapshot of the parameter table is picked up without restarting the query.
        lake.create_tables(spark, (lake.DETECTOR_PARAMS,))
        learned = F.broadcast(spark.sql(lake.params_by_type_sql()))
        detector_input = detector_input.join(learned, "device_type", "left").select(
            *INPUT_COLUMNS, *PARAM_INPUT_COLUMNS)
        log.info("detector parameters: learned, from %s", lake.DETECTOR_PARAMS)
    anomalies = (
        detector_input
        .groupBy("device_id")
        .applyInPandasWithState(
            make_detect_fn(cfg.detector_params(), cfg.offline_after_ms, cfg.file_offline_after_ms,
                           emit_levels=True),
            outputStructType=ANOMALY_SCHEMA,
            stateStructType=STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
        )
    )

    def write_anomalies(batch: DataFrame, batch_id: int) -> None:
        everything = [r.asDict() for r in batch.collect()]
        if not everything:
            return
        written_ms = int(time.time() * 1000)
        # Level rows are not alerts: they feed the site-wide check.
        levels = [r for r in everything if r["kind"] == "level"]
        rows = [r for r in everything if r["kind"] != "level"]
        events = correlation.levels(
            [(r["site"], r["device_id"], r["metric"], r["score"], r["source"]) for r in levels], written_ms)
        for a in events:
            (log.warning if a.state == "firing" else log.info)("%s %s: %s", a.check, a.state, a.message)
        fired, folded = sites.offline(
            [(r["site"], r["device_id"], r["event_ms"]) for r in rows if r["kind"] == "offline"], written_ms
        )
        fired += events
        to_send = [r for r in rows if not (r["kind"] == "offline" and r["device_id"] in folded)
                   and not (r["kind"] in ("drift", "zscore") and correlation.is_open(r["site"], r["metric"]))]
        lines = [
            to_line(
                "anomalies",
                {"device_id": r["device_id"], "site": r["site"], "device_type": r["device_type"],
                 "kind": r["kind"], "metric": r["metric"]},
                {"value": r["value"], "score": r["score"], "fault": r["fault"], "fault_id": r["fault_id"]},
                r["event_ms"],
            )
            for r in rows
        ]
        for source in ("kafka", "file"):
            point_lags = sorted(written_ms - r["event_ms"] for r in rows
                                if r["kind"] != "offline" and r["source"] == source)
            if point_lags:
                lines.append(
                    to_line(
                        "alert_latency",
                        {"source": source},
                        {
                            "alerts": len(point_lags),
                            "lat_p50_ms": float(point_lags[len(point_lags) // 2]),
                            "lat_max_ms": float(point_lags[-1]),
                        },
                        written_ms,
                    )
                )
        lines.append(to_line("alert_routing", {}, {"sent": len(to_send), "folded": len(rows) - len(to_send)},
                             written_ms))
        touched = {(r["site"], r["metric"]) for r in levels}
        for site, metric in sorted(touched):
            median, devices = correlation.medians.get((site, metric), (None, 0))
            base = correlation.baseline.get((site, metric), (None, 0))[0]
            if median is not None and base is not None:
                lines.append(to_line("site_levels", {"site": site, "metric": metric},
                                     {"median": float(median), "baseline": float(base),
                                      "off": float(median - base), "devices": int(devices),
                                      "open": int(correlation.is_open(site, metric))}, written_ms))
        sink.write(lines + ops_lines(fired))
        publish_site_alerts(fired)
        if not to_send:
            return
        (
            spark.createDataFrame(to_send, ANOMALY_SCHEMA)
            .select(F.col("device_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
            .option("topic", cfg.alert_topic)
            .save()
        )

    # ---- 3. throughput, latency and ground truth -------------------------------
    def write_pipeline(batch: DataFrame, batch_id: int) -> None:
        batch = (
            batch.select("device_id", "site", "ts", "kafka_ts", "fault", "fault_id", "source", "uploaded_ms")
            .withColumn("offset_ms", F.expr("unix_millis(kafka_ts)") - F.col("ts"))
            .persist()
        )
        try:
            n = batch.count()  # materialise first, so latency covers reading from Kafka
            if n == 0:
                return
            now_ms = int(time.time() * 1000)
            per_source = (
                batch.groupBy("source")
                .agg(
                    F.count(F.lit(1)).alias("n"),
                    F.percentile_approx(F.lit(now_ms) - F.col("ts"), [0.5, 0.95, 0.99], 1000).alias("q"),
                    F.max(F.lit(now_ms) - F.col("ts")).alias("mx"),
                    F.percentile_approx("offset_ms", [0.5, 0.95], 1000).alias("produce"),
                    F.percentile_approx(F.col("uploaded_ms") - F.col("ts"), 0.5, 1000).alias("upload"),
                    F.avg(F.when(F.col("offset_ms") > rules.late_after_ms, 1.0).otherwise(0.0)).alias("late"),
                )
                .collect()
            )
            # One small row per device (a few hundred) feeds both the clock check and the site roll-up.
            per_device = (
                batch.groupBy("site", "device_id", "source")
                .agg(F.percentile_approx("offset_ms", 0.5, 100).alias("offset"), F.count(F.lit(1)).alias("n"))
                .collect()
            )
            # Clock and lateness checks only mean something for readings sent straight to Kafka:
            # a gateway file is late by design.
            off_clock = {r.device_id: float(r.offset) for r in per_device
                         if r.source == "kafka" and r.n >= 5 and abs(r.offset) > rules.max_clock_offset_ms}
            per_site: dict[str, int] = {}
            for r in per_device:
                per_site[r.site] = per_site.get(r.site, 0) + 1
            kafka_late = next((float(r.late) for r in per_source if r.source == "kafka"), 0.0)
            alerts = stream_checks.ingest(kafka_late, off_clock, now_ms)
            site_changes = sites.devices_seen(per_site, now_ms)
            publish_site_alerts(site_changes)
            lines = [
                to_line(
                    "pipeline",
                    {"source": r.source},
                    {
                        "records": int(r.n),
                        "lat_p50_ms": float(r.q[0]),
                        "lat_p95_ms": float(r.q[1]),
                        "lat_p99_ms": float(r.q[2]),
                        "lat_max_ms": float(r.mx),
                        "produce_p50_ms": float(r.produce[0]),
                        "produce_p95_ms": float(r.produce[1]),
                        "upload_p50_ms": float(r.upload) if r.upload is not None else None,
                        "late_share": float(r.late),
                        "off_clock_devices": len(off_clock) if r.source == "kafka" else None,
                        "batch_id": int(batch_id),
                    },
                    now_ms,
                )
                for r in per_source
            ]
            faults = (
                batch.where(F.col("fault") != "")
                .groupBy("device_id", "site", "fault", "fault_id")
                .agg(F.min("ts").alias("first_ms"), F.max("ts").alias("last_ms"), F.count(F.lit(1)).alias("n"))
                .collect()
            )
            for f in faults:
                lines.append(
                    to_line(
                        "faults",
                        {"device_id": f.device_id, "site": f.site, "kind": f.fault},
                        {"fault_id": int(f.fault_id), "last_ms": int(f.last_ms), "readings": int(f.n)},
                        int(f.first_ms),
                    )
                )
            sink.write(lines + ops_lines(alerts + site_changes))
        finally:
            batch.unpersist()

    def start(df: DataFrame, name: str, fn, mode: str, trigger: str):
        return (
            df.writeStream.queryName(name)
            .outputMode(mode)
            .foreachBatch(fn)
            .option("checkpointLocation", f"{cfg.checkpoint_dir}/{name}")
            .trigger(processingTime=trigger)
            .start()
        )

    def start_raw():
        # Appends to an Iceberg table: one commit (snapshot) per trigger, files partitioned
        # by hour of event time. fanout: rows don't arrive sorted by partition.
        return (
            readings.writeStream.queryName("raw_to_lake")
            .format("iceberg")
            .outputMode("append")
            .option("fanout-enabled", "true")
            .option("checkpointLocation", f"{cfg.checkpoint_dir}/raw_to_lake")
            .trigger(processingTime=cfg.trigger_raw)
            .toTable(lake.READINGS)
        )

    starters = {
        "pipeline": lambda: start(readings, "pipeline", write_pipeline, "append", cfg.trigger_pipeline),
        "anomalies": lambda: start(anomalies, "anomalies", write_anomalies, "append", cfg.trigger_anomalies),
        "aggregates": lambda: start(windowed(), "aggregates", write_aggregates, "update", cfg.trigger_aggregates),
    }
    if cfg.landing_path:
        starters["files_to_kafka"] = lambda: start_files_to_kafka(spark, cfg)
    if cfg.lake:
        lake.create_tables(spark, (lake.READINGS,))
        starters["raw_to_lake"] = start_raw
    running = {name: begin() for name, begin in starters.items()}
    log.info("streaming queries started")
    supervise(spark, running, starters, sink)


def supervise(spark: SparkSession, running: dict, starters: dict, sink: InfluxSink, max_restarts: int = 10) -> None:
    """Restart a failed query from its checkpoint instead of taking the whole
    driver down with it, so one query's failure (an executor lost mid-shuffle,
    say) doesn't stop the others. Gives up, and lets the container restart the
    driver, after ``max_restarts`` restarts of one query."""
    restarts = dict.fromkeys(running, 0)
    while True:
        spark.streams.awaitAnyTermination()
        spark.streams.resetTerminated()
        for name, query in list(running.items()):
            if query.isActive:
                continue
            error = query.exception()
            restarts[name] += 1
            now_ms = int(time.time() * 1000)
            log.error("query %s stopped (%s); restart %d from its checkpoint", name, error, restarts[name])
            sink.write(ops_lines([OpsAlert("query_restarted", name, "firing", float(restarts[name]), 0.0, now_ms,
                                           f"{name} failed and was restarted ({restarts[name]} so far)")]))
            if restarts[name] > max_restarts:
                raise RuntimeError(f"query {name} keeps failing") from None
            time.sleep(min(30, 5 * restarts[name]))
            running[name] = starters[name]()

if __name__ == "__main__":
    main()
