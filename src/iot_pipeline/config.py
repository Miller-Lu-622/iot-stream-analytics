"""Settings, all overridable through environment variables (see docker-compose.yml)."""
from __future__ import annotations

import os
from dataclasses import dataclass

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
    raw_path: str = _env("RAW_PATH", "")  # e.g. hdfs://namenode:8020/iot/raw/readings; empty = don't archive
    trigger_raw: str = _env("TRIGGER_RAW", "30 seconds")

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
    stats_every_s: float = float(_env("STATS_EVERY_SECONDS", "10"))
