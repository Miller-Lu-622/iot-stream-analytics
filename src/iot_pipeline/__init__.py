"""Real-time IoT sensor analytics: Kafka -> Spark Structured Streaming -> InfluxDB -> Grafana."""

METRICS = ("temperature", "humidity", "vibration", "power")
FAULT_KINDS = ("spike", "drift", "stuck", "dropout")
