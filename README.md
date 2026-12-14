# IoT stream analytics

A real-time sensor analytics pipeline: simulated IoT devices publish to **Kafka**,
**Spark Structured Streaming** aggregates the readings and detects anomalies per
device, results land in **InfluxDB**, and **Grafana** shows the fleet, the alerts
and the pipeline's own health. One `docker compose up` starts all of it.

The simulator labels every fault it injects, so detection quality is measured
(precision, recall, detection delay), not just eyeballed.

> **Status:** the detector, simulator and evaluation are tested and the
> detection numbers below come from an offline replay. Live throughput and
> latency figures and dashboard screenshots from the full Docker stack are
> still to come.

```mermaid
flowchart LR
    sim["Device simulator<br/>200 devices x 5 Hz<br/>labelled faults"] -->|sensor-readings| kafka[(Kafka)]
    kafka --> agg & det & pipe
    subgraph spark [Spark Structured Streaming]
        agg["10 s windows<br/>watermark 30 s"]
        det["per-device state<br/>applyInPandasWithState"]
        pipe["throughput and<br/>latency per batch"]
    end
    agg --> influx[(InfluxDB)]
    det --> influx
    det -->|alerts| kafka
    pipe --> influx
    influx --> grafana["Grafana"]
```

## What it does

| Stage | How |
|---|---|
| Ingest | Kafka 4 (KRaft, no ZooKeeper), readings keyed by device id so each device's readings stay ordered within a partition. A share of readings arrives 2-15 s late. |
| Aggregation | 10 s event-time windows per device (avg/min/max of every metric) with a 30 s watermark, in `update` mode, upserted into InfluxDB. |
| Anomaly detection | `applyInPandasWithState` keeps a detector per device in Spark's state store (RocksDB). Alerts go to InfluxDB and to a Kafka `alerts` topic. |
| Offline devices | A processing-time timeout on the per-device state raises an `offline` alert when a device is quiet for 30 s. |
| Self-monitoring | A `StreamingQueryListener` writes Spark's progress (rows/s, batch duration, state size) for every query; a third query records throughput and event-to-Spark latency per micro-batch. |
| Dashboard | Grafana, provisioned from files: throughput, latency, per-site temperature, alerts by kind, and an alert log next to the ground truth. |

### Detection

Each metric of each device keeps a fast average (alpha 0.1), a slow average
(alpha 0.002) and a noise estimate from the one-step residual against the fast
average, which keeps slow trends such as the daily cycle out of the noise.

| Alert | Rule | Catches |
|---|---|---|
| `zscore` | residual ≥ 5 noise standard deviations | spikes |
| `drift` | fast and slow averages ≥ 4 standard deviations apart, once per episode | slow calibration drift |
| `stuck` | same value 25 times in a row | frozen sensors |
| `offline` | no readings for 30 s | dropouts |

Faulty values never update the baselines, so a fault can't teach the detector
that it is normal; a shift that lasts 600 readings (2 minutes) is accepted as
the new level. The detector is plain Python (`src/iot_pipeline/detector.py`),
so it is unit tested and can be replayed without Kafka or Spark.

## Run it

Needs Docker with about 6 GB of memory.

```bash
make up          # or: docker compose up -d --build
```

| | |
|---|---|
| Grafana | http://localhost:3000 (dashboard opens by default; admin/admin to edit) |
| Spark UI | http://localhost:4040 |
| InfluxDB | http://localhost:8086 (admin / local-dev-password) |
| Kafka from the host | `localhost:29092` |

Change the load with environment variables, for example
`DEVICES=2000 RATE_HZ=10 docker compose up -d simulator` for 20,000 readings/s.

After a few minutes, summarise the run straight from InfluxDB:

```bash
make report      # throughput, latency, precision/recall for the last 5 minutes
```

Watch alerts as they are produced:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic alerts
```

`make down` stops everything and keeps the data; `make clean` also deletes
InfluxDB data and Spark checkpoints.

## Results

### Detection quality (offline replay)

`python -m iot_pipeline.replay --devices 60 --minutes 30` runs the same
simulator and per-device state function in simulated time, 2 s micro-batches,
540,000 readings:

| Fault | Episodes | Caught | Recall | Median delay |
|---|---|---|---|---|
| spike | 92 | 90 | 97.8% | 0 s |
| drift | 61 | 59 | 96.7% | 18.8 s |
| stuck | 60 | 60 | 100% | 5 s |
| dropout | 38 | 38 | 100% | - |

251 alerts, 247 true, 4 false: **precision 98.4%**, about one false alert per
135,000 readings. A smaller version of this replay runs in CI as a regression
test.

### Live pipeline

_To be filled in from `make report` runs at increasing load._

## Layout

```
src/iot_pipeline/
  devices.py      simulated devices and labelled fault injection
  simulator.py    Kafka producer (confluent-kafka)
  detector.py     per-device detector (plain Python)
  stateful.py     the applyInPandasWithState function, including offline timeouts
  stream_job.py   the Spark job: three streaming queries and a progress listener
  lineproto.py    InfluxDB line protocol
  evaluation.py   precision / recall / delay against fault labels
  replay.py       offline replay of simulator + detector
  report.py       run summary from InfluxDB
docker/           Spark and simulator images
grafana/          provisioned data source and dashboard
tests/            pytest, no Spark or Kafka needed
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

CI runs ruff, the tests (including the replay regression test) and builds both
images.

## Design notes

- **Three queries on one topic** rather than one query with several sinks:
  each has its own trigger interval and checkpoint, so a slow InfluxDB write for
  aggregates cannot hold back alerts.
- **InfluxDB writes happen on the driver** in `foreachBatch`. Aggregates and
  alerts are small after Spark has reduced them, and it keeps the InfluxDB client
  out of the executors. Raw readings are not stored.
- **Update mode for windows**: a window's row is rewritten as late readings
  arrive until the watermark passes; InfluxDB overwrites a point with the same
  tags and timestamp, so the sink is idempotent.
- **Exactly-once** holds for Spark state (checkpointed); the InfluxDB sink is
  idempotent, and the Kafka alert sink is at-least-once, so a consumer should
  de-duplicate on `(device_id, event_ms, kind, metric)`.
- **Local mode** (`local[*]`) keeps the demo to one machine. The job has no
  local assumptions, so it runs on a cluster by changing `--master`.

## License

MIT
