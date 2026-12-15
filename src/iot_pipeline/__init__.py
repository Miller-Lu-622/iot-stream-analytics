"""Real-time IoT sensor analytics: Kafka -> Spark Structured Streaming -> InfluxDB -> Grafana."""

METRICS = ("temperature", "humidity", "vibration", "power")
FAULT_KINDS = ("spike", "drift", "stuck", "dropout")  # per-device faults
OUTAGE = "outage"  # a whole site goes quiet (see devices.SiteOutages)
