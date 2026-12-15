"""Real-time IoT sensor analytics: Kafka -> Spark Structured Streaming -> InfluxDB -> Grafana."""

METRICS = ("temperature", "humidity", "vibration", "power")
FAULT_KINDS = ("spike", "drift", "stuck", "dropout")  # per-device faults
OUTAGE = "outage"  # a whole site goes quiet (see devices.SiteOutages)
SITE_EVENT = "site_event"  # one metric moves at every device of a site (see devices.SiteEvents)
