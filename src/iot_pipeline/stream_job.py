"""Spark Structured Streaming job.

Three streaming queries read the same Kafka topic:

* ``aggregates``: 10 s event-time windows per device (avg/min/max per metric),
  with a watermark for late readings, upserted into InfluxDB.
* ``anomalies``: per-device stateful detection (``applyInPandasWithState``),
  written to InfluxDB and to the Kafka ``alerts`` topic. Devices that go
  quiet raise an ``offline`` alert through a processing-time timeout.
* ``pipeline``: per micro-batch throughput and event-to-Spark latency, plus the
  simulator's fault labels (ground truth for the detection report).
* ``raw_to_hdfs`` (when ``RAW_PATH`` is set): every reading archived as Parquet,
  partitioned by event date and hour, for the per-minute batch job
  (``batch_job.py``) and ad hoc Spark SQL.

A ``StreamingQueryListener`` writes Spark's own progress metrics (input and
processed rows per second, batch duration) for every query.

    spark-submit run_stream.py
"""
from __future__ import annotations

import logging
import time
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.state import GroupStateTimeout

from iot_pipeline import METRICS
from iot_pipeline.config import StreamConfig
from iot_pipeline.influx import InfluxSink
from iot_pipeline.lineproto import to_line
from iot_pipeline.stateful import ANOMALY_SCHEMA, INPUT_COLUMNS, STATE_SCHEMA, make_detect_fn

log = logging.getLogger("stream_job")

READING_SCHEMA = (
    "device_id string, site string, device_type string, ts long, seq long, "
    + ", ".join(f"{m} double" for m in METRICS)
    + ", fault string, fault_id long"
)


class ProgressToInflux(StreamingQueryListener):
    def __init__(self, sink: InfluxSink):
        self.sink = sink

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
            self.sink.write([to_line("spark_progress", {"query": p.name}, fields, ts_ms)])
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
        .withColumn("event_time", F.expr("timestamp_millis(ts)"))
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
    spark.streams.addListener(ProgressToInflux(sink))
    readings = build_readings(spark, cfg)

    # ---- 1. windowed aggregates ------------------------------------------------
    aggs = [F.count(F.lit(1)).alias("readings")]
    for m in METRICS:
        aggs += [F.avg(m).alias(f"{m}_avg"), F.min(m).alias(f"{m}_min"), F.max(m).alias(f"{m}_max")]
    windowed = (
        readings.withWatermark("event_time", cfg.watermark)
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
    anomalies = (
        readings.select(*INPUT_COLUMNS)
        .groupBy("device_id")
        .applyInPandasWithState(
            make_detect_fn(cfg.detector_params(), cfg.offline_after_ms),
            outputStructType=ANOMALY_SCHEMA,
            stateStructType=STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
        )
    )

    def write_anomalies(batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        if not rows:
            return
        written_ms = int(time.time() * 1000)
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
        point_lags = sorted(written_ms - r["event_ms"] for r in rows if r["kind"] != "offline")
        if point_lags:
            lines.append(
                to_line(
                    "alert_latency",
                    {},
                    {
                        "alerts": len(point_lags),
                        "lat_p50_ms": float(point_lags[len(point_lags) // 2]),
                        "lat_max_ms": float(point_lags[-1]),
                    },
                    written_ms,
                )
            )
        sink.write(lines)
        (
            spark.createDataFrame(rows, ANOMALY_SCHEMA)
            .select(F.col("device_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
            .option("topic", cfg.alert_topic)
            .save()
        )

    # ---- 3. throughput, latency and ground truth -------------------------------
    def write_pipeline(batch: DataFrame, batch_id: int) -> None:
        batch = batch.select("device_id", "ts", "kafka_ts", "fault", "fault_id").persist()
        try:
            n = batch.count()  # materialise first, so latency covers reading from Kafka
            if n == 0:
                return
            now_ms = int(time.time() * 1000)
            stats = batch.agg(
                F.percentile_approx(F.lit(now_ms) - F.col("ts"), [0.5, 0.95, 0.99], 1000).alias("q"),
                F.max(F.lit(now_ms) - F.col("ts")).alias("mx"),
                F.percentile_approx(
                    F.expr("unix_millis(kafka_ts)") - F.col("ts"), [0.5, 0.95], 1000
                ).alias("produce"),
            ).first()
            lines = [
                to_line(
                    "pipeline",
                    {},
                    {
                        "records": n,
                        "lat_p50_ms": float(stats.q[0]),
                        "lat_p95_ms": float(stats.q[1]),
                        "lat_p99_ms": float(stats.q[2]),
                        "lat_max_ms": float(stats.mx),
                        "produce_p50_ms": float(stats.produce[0]),
                        "produce_p95_ms": float(stats.produce[1]),
                        "batch_id": int(batch_id),
                    },
                    now_ms,
                )
            ]
            faults = (
                batch.where(F.col("fault") != "")
                .groupBy("device_id", "fault", "fault_id")
                .agg(F.min("ts").alias("first_ms"), F.max("ts").alias("last_ms"), F.count(F.lit(1)).alias("n"))
                .collect()
            )
            for f in faults:
                lines.append(
                    to_line(
                        "faults",
                        {"device_id": f.device_id, "kind": f.fault},
                        {"fault_id": int(f.fault_id), "last_ms": int(f.last_ms), "readings": int(f.n)},
                        int(f.first_ms),
                    )
                )
            sink.write(lines)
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

    if cfg.raw_path:
        (
            readings.withColumn("date", F.date_format("event_time", "yyyy-MM-dd"))
            .withColumn("hour", F.hour("event_time"))
            .drop("event_time")
            .writeStream.queryName("raw_to_hdfs")
            .format("parquet")
            .option("path", cfg.raw_path)
            .option("checkpointLocation", f"{cfg.checkpoint_dir}/raw_to_hdfs")
            .partitionBy("date", "hour")
            .outputMode("append")
            .trigger(processingTime=cfg.trigger_raw)
            .start()
        )
    start(readings, "pipeline", write_pipeline, "append", cfg.trigger_pipeline)
    start(anomalies, "anomalies", write_anomalies, "append", cfg.trigger_anomalies)
    start(windowed, "aggregates", write_aggregates, "update", cfg.trigger_aggregates)
    log.info("streaming queries started")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
