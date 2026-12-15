"""Settings, all overridable through environment variables (see docker-compose.yml)."""
from __future__ import annotations

import os
from dataclasses import dataclass

from iot_pipeline.checks import CheckRules, parse_interval
from iot_pipeline.detector import DetectorParams


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class StreamConfig:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "kafka:9092")
    input_topic: str = _env("INPUT_TOPIC", "sensor-readings")
    alert_topic: str = _env("ALERT_TOPIC", "alerts")
    influx_url: str = _env("INFLUX_URL", "http://influxdb:8086")
    influx_token: str = _env("INFLUX_TOKEN", "local-dev-token")
    influx_org: str = _env("INFLUX_ORG", "iot")
    influx_bucket: str = _env("INFLUX_BUCKET", "iot")
    checkpoint_dir: str = _env("CHECKPOINT_DIR", "/checkpoints")
    window: str = _env("WINDOW", "10 seconds")
    watermark: str = _env("WATERMARK", "30 seconds")
    max_offsets_per_trigger: int = int(_env("MAX_OFFSETS_PER_TRIGGER", "500000"))
    shuffle_partitions: int = int(_env("SHUFFLE_PARTITIONS", "4"))
    trigger_pipeline: str = _env("TRIGGER_PIPELINE", "5 seconds")
    trigger_anomalies: str = _env("TRIGGER_ANOMALIES", "5 seconds")
    trigger_aggregates: str = _env("TRIGGER_AGGREGATES", "10 seconds")
    offline_after_ms: int = int(float(_env("OFFLINE_AFTER_SECONDS", "30")) * 1000)
    lake: bool = _env("LAKE", "0") == "1"  # archive every reading to the Iceberg table lake.iot.readings
    # "learned": join the parameters the batch job learns (lake.iot.detector_params); "fixed": defaults only
    detector_params_mode: str = _env("DETECTOR_PARAMS", "fixed")
    trigger_raw: str = _env("TRIGGER_RAW", "30 seconds")
    landing_path: str = _env("LANDING_PATH", "")  # gateway files, e.g. hdfs://namenode:8020/iot/landing
    landed_path: str = _env("LANDED_PATH", "hdfs://namenode:8020/iot/landed")  # where read files are moved
    trigger_files: str = _env("TRIGGER_FILES", "10 seconds")
    file_watermark: str = _env("FILE_WATERMARK", "3 minutes")
    file_offline_after_ms: int = int(float(_env("FILE_OFFLINE_AFTER_SECONDS", "180")) * 1000)
    metrics_every_s: float = float(_env("SPARK_METRICS_SECONDS", "30"))
    master_ui: str = _env("SPARK_MASTER_UI", "")  # default: port 8080 on the spark:// master's host

    def trigger_ms(self) -> dict[str, int]:
        return {
            "pipeline": parse_interval(self.trigger_pipeline),
            "anomalies": parse_interval(self.trigger_anomalies),
            "aggregates": parse_interval(self.trigger_aggregates),
            "raw_to_lake": parse_interval(self.trigger_raw),
            "files_to_kafka": parse_interval(self.trigger_files),
        }

    @staticmethod
    def check_rules() -> CheckRules:
        return CheckRules(
            max_trigger_load=float(_env("MAX_TRIGGER_LOAD", "1.0")),
            slow_batches=int(_env("SLOW_BATCHES", "3")),
            max_clock_offset_ms=float(_env("MAX_CLOCK_OFFSET_SECONDS", "5")) * 1000,
            max_late_share=float(_env("MAX_LATE_SHARE", "0.05")),
            min_completeness=float(_env("MIN_COMPLETENESS", "0.8")),
            site_window_ms=int(float(_env("SITE_WINDOW_SECONDS", "60")) * 1000),
            site_min_devices=int(_env("SITE_MIN_DEVICES", "5")),
            site_min_share=float(_env("SITE_MIN_SHARE", "0.3")),
        )

    @staticmethod
    def detector_params() -> DetectorParams:
        return DetectorParams(
            threshold=float(_env("Z_THRESHOLD", "5.0")),
            drift_threshold=float(_env("DRIFT_THRESHOLD", "4.0")),
            warmup=int(_env("WARMUP_READINGS", "100")),
            stuck_after=int(_env("STUCK_AFTER", "25")),
            relearn_after=int(_env("RELEARN_AFTER", "600")),
        )


@dataclass(frozen=True)
class SimulatorConfig:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "kafka:9092")
    topic: str = _env("INPUT_TOPIC", "sensor-readings")
    devices: int = int(_env("DEVICES", "200"))
    sites: int = int(_env("SITES", "8"))
    rate_hz: float = float(_env("RATE_HZ", "5"))
    fault_rate: float = float(_env("FAULT_RATE", "0.0005"))
    late_fraction: float = float(_env("LATE_FRACTION", "0.005"))
    seed: int = int(_env("SEED", "7"))
    site_outage_every_minutes: float = float(_env("SITE_OUTAGE_EVERY_MINUTES", "10"))  # 0 = never
    site_event_every_minutes: float = float(_env("SITE_EVENT_EVERY_MINUTES", "5"))  # 0 = never
    clock_offset_devices: int = int(_env("CLOCK_OFFSET_DEVICES", "0"))
    clock_offset_seconds: float = float(_env("CLOCK_OFFSET_SECONDS", "-40"))  # negative = clock behind
    file_sites: str = _env("FILE_SITES", "")  # comma-separated sites whose gateway uploads files to HDFS
    webhdfs_url: str = _env("WEBHDFS_URL", "http://namenode:9870")
    landing_dir: str = _env("LANDING_DIR", "/iot/landing")
    stats_every_s: float = float(_env("STATS_EVERY_SECONDS", "10"))
