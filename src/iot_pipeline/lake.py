"""Iceberg tables on HDFS: raw readings, per-minute and per-hour rollups, upkeep.

Catalog ``lake`` is an Iceberg Hadoop catalog whose warehouse is a directory
on HDFS, so the tables need nothing but HDFS. Three tables in ``lake.iot``:

* ``readings``: every reading, appended by the stream job every 30 s, hidden
  partitioning by hour of event time. Readers filter on ``event_time`` and
  Iceberg prunes partitions; nobody needs to know the directory layout.
* ``site_minute``: the batch job's per-site, per-minute report, upserted
  with ``MERGE INTO`` on (site, minute_ms), so re-running a minute is safe.
* ``site_hour``: hourly rollup of ``site_minute``, merged the same way.
* ``detector_params``: detector parameters per device type and metric,
  learnt from ``readings`` by the batch job (``tuning.py``) and overwritten
  each time, so its snapshots are the history of what was learnt. The stream
  job joins them onto every reading (``params_by_type_sql``).

Upkeep (``maintain``), run by the batch job every few minutes:

* compaction: a stream that commits every 30 s writes many small files;
  ``rewrite_data_files`` merges those of closed hours into large ones;
* snapshot expiry: every commit is a snapshot (that is what makes time
  travel work); old ones are expired so metadata and unreferenced files go;
* retention: readings older than ``LAKE_RETENTION_HOURS`` are deleted.
"""
from __future__ import annotations

import time
from dataclasses import dataclass

from pyspark.sql import SparkSession

from iot_pipeline import METRICS

CATALOG = "lake"
NAMESPACE = f"{CATALOG}.iot"
READINGS = f"{NAMESPACE}.readings"
SITE_MINUTE = f"{NAMESPACE}.site_minute"
SITE_HOUR = f"{NAMESPACE}.site_hour"
DETECTOR_PARAMS = f"{NAMESPACE}.detector_params"
HOUR_MS = 3_600_000


def configure(builder: SparkSession.Builder, warehouse: str) -> SparkSession.Builder:
    """Register the ``lake`` catalog and Iceberg's SQL extensions (MERGE, CALL)."""
    return (
        builder.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
    )


_METRIC_COLS = ", ".join(f"{m} DOUBLE" for m in METRICS)

READINGS_DDL = f"""
CREATE TABLE IF NOT EXISTS {READINGS} (
  device_id STRING, site STRING, device_type STRING, ts BIGINT, seq BIGINT, {_METRIC_COLS},
  fault STRING, fault_id BIGINT, source STRING, uploaded_ms BIGINT,
  kafka_ts TIMESTAMP, kafka_partition INT, kafka_offset BIGINT, event_time TIMESTAMP
) USING iceberg
PARTITIONED BY (hours(event_time))
TBLPROPERTIES ('write.target-file-size-bytes' = '134217728', 'commit.manifest.min-count-to-merge' = '20')
"""

SITE_MINUTE_DDL = f"""
CREATE TABLE IF NOT EXISTS {SITE_MINUTE} (
  site STRING, minute_ms BIGINT, readings BIGINT, distinct_readings BIGINT, devices BIGINT,
  known_devices BIGINT, expected_readings DOUBLE, completeness DOUBLE, faulty_readings BIGINT,
  late_readings BIGINT, file_readings BIGINT, duplicates BIGINT,
  {", ".join(f"{m}_avg DOUBLE" for m in METRICS)}, minute TIMESTAMP
) USING iceberg
PARTITIONED BY (days(minute))
"""

SITE_HOUR_DDL = f"""
CREATE TABLE IF NOT EXISTS {SITE_HOUR} (
  site STRING, hour TIMESTAMP, minutes BIGINT, readings BIGINT, devices_max BIGINT,
  completeness_avg DOUBLE, completeness_min DOUBLE, late_readings BIGINT, file_readings BIGINT,
  duplicates BIGINT, faulty_readings BIGINT
) USING iceberg
PARTITIONED BY (days(hour))
"""


DETECTOR_PARAMS_DDL = f"""
CREATE TABLE IF NOT EXISTS {DETECTOR_PARAMS} (
  device_type STRING, metric STRING, devices BIGINT, readings BIGINT, noise_scale DOUBLE, resolution DOUBLE,
  z_quantile DOUBLE, run_quantile DOUBLE, threshold DOUBLE, stuck_after BIGINT, min_std DOUBLE,
  learnt_at TIMESTAMP, history_minutes BIGINT
) USING iceberg
"""

ALL_TABLES = (READINGS, SITE_MINUTE, SITE_HOUR, DETECTOR_PARAMS)


def create_tables(spark: SparkSession, which: tuple[str, ...] = ALL_TABLES) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    ddl = {READINGS: READINGS_DDL, SITE_MINUTE: SITE_MINUTE_DDL, SITE_HOUR: SITE_HOUR_DDL,
           DETECTOR_PARAMS: DETECTOR_PARAMS_DDL}
    for table in which:
        spark.sql(ddl[table])


SITE_MINUTE_COLUMNS = [
    "site", "minute_ms", "readings", "distinct_readings", "devices", "known_devices", "expected_readings",
    "completeness", "faulty_readings", "late_readings", "file_readings", "duplicates",
    *(f"{m}_avg" for m in METRICS),
]


def merge_site_minute(spark: SparkSession, view: str) -> None:
    """Upsert the per-minute report rows in temp view ``view`` (it may carry extra columns)."""
    cols = ", ".join(SITE_MINUTE_COLUMNS)
    spark.sql(f"""
        MERGE INTO {SITE_MINUTE} t
        USING (SELECT {cols}, timestamp_millis(minute_ms) AS minute FROM {view}) s
        ON t.site = s.site AND t.minute_ms = s.minute_ms
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def merge_site_hour(spark: SparkSession, first_ms: int, end_ms: int) -> None:
    """Recompute the hours touching [first_ms, end_ms) from ``site_minute`` and upsert them."""
    lo, hi = first_ms // HOUR_MS * HOUR_MS, (end_ms + HOUR_MS - 1) // HOUR_MS * HOUR_MS
    spark.sql(f"""
        MERGE INTO {SITE_HOUR} t
        USING (
          SELECT site, date_trunc('HOUR', minute) AS hour, count(*) AS minutes, sum(readings) AS readings,
                 max(devices) AS devices_max, avg(completeness) AS completeness_avg,
                 min(completeness) AS completeness_min, sum(late_readings) AS late_readings,
                 sum(file_readings) AS file_readings, sum(duplicates) AS duplicates,
                 sum(faulty_readings) AS faulty_readings
          FROM {SITE_MINUTE}
          WHERE minute_ms >= {lo} AND minute_ms < {hi}
          GROUP BY site, date_trunc('HOUR', minute)
        ) s
        ON t.site = s.site AND t.hour = s.hour
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def expire_snapshots(spark: SparkSession, table: str, older_than_ms: int, retain_last: int) -> None:
    """Expire old snapshots with Iceberg's table API, in the driver.

    The ``expire_snapshots`` procedure finds unreferenced files with a Spark
    job; under ``local[1]`` that job stalled for good with tasks pending and
    the core idle. These tables' metadata is small, so the plain API, which
    works out the files to delete in the driver, is the simpler tool.
    """
    jvm = spark.sparkContext._jvm
    t = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    t.expireSnapshots().expireOlderThan(older_than_ms).retainLast(retain_last).commit()


def params_by_type_sql() -> str:
    """One row per device type, with ``threshold_<metric>``, ``stuck_after_<metric>`` and
    ``min_std_<metric>`` columns: the shape the detector's state function reads."""
    cols = ", ".join(
        f"max(CASE WHEN metric = '{m}' THEN {k} END) AS {k}_{m}"
        for k in ("threshold", "stuck_after", "min_std") for m in METRICS
    )
    return f"SELECT device_type, {cols} FROM {DETECTOR_PARAMS} GROUP BY device_type"


@dataclass
class TableState:
    data_files: int
    data_bytes: int
    snapshots: int


def table_state(spark: SparkSession, table: str) -> TableState:
    files = spark.sql(f"SELECT count(*) AS n, coalesce(sum(file_size_in_bytes), 0) AS b FROM {table}.files").first()
    snaps = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()
    return TableState(int(files.n), int(files.b), int(snaps.n))


@dataclass
class Upkeep:
    files_before: int
    files_after: int
    rewritten_files: int
    added_files: int
    snapshots_before: int
    snapshots_after: int
    deleted_rows_before_ms: int
    duration_ms: int


def maintain(spark: SparkSession, now_ms: int, retention_hours: float, keep_snapshots_minutes: float) -> Upkeep:
    """Compact closed hours of ``readings``, apply retention, expire old snapshots."""
    started = time.time()
    before = table_state(spark, READINGS)
    current_hour_ms = now_ms // HOUR_MS * HOUR_MS
    # Only closed hours: the stream is still appending to the current one.
    rewrite = spark.sql(f"""
        CALL {CATALOG}.system.rewrite_data_files(
          table => '{READINGS.split('.', 1)[1]}',
          where => 'event_time < timestamp_millis({current_hour_ms})',
          options => map('min-input-files', '5', 'partial-progress.enabled', 'true')
        )
    """).first()
    cutoff_ms = now_ms - int(retention_hours * HOUR_MS)
    spark.sql(f"DELETE FROM {READINGS} WHERE event_time < timestamp_millis({cutoff_ms})")
    older_than_ms = now_ms - int(keep_snapshots_minutes * 60_000)
    for table in ALL_TABLES:
        expire_snapshots(spark, table, older_than_ms, retain_last=5)
    after = table_state(spark, READINGS)
    return Upkeep(
        files_before=before.data_files,
        files_after=after.data_files,
        rewritten_files=int(rewrite.rewritten_data_files_count),
        added_files=int(rewrite.added_data_files_count),
        snapshots_before=before.snapshots,
        snapshots_after=after.snapshots,
        deleted_rows_before_ms=cutoff_ms,
        duration_ms=int((time.time() - started) * 1000),
    )
