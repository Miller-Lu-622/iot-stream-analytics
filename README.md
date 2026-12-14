# IoT stream analytics

A real-time sensor analytics pipeline: simulated IoT devices publish to **Kafka**,
**Spark Structured Streaming** aggregates the readings and detects anomalies per
device, results land in **InfluxDB**, and **Grafana** shows the fleet, the alerts
and the pipeline's own health. Every raw reading is also archived to **HDFS** as
Parquet, where a **Spark batch job** checks each minute of data independently of
the stream. One `docker compose up` starts all of it.

The simulator labels every fault it injects, so detection quality is measured
(precision, recall, detection delay), not just eyeballed.

![Grafana dashboard](docs/dashboard.png)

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
    kafka --> raw["raw archive<br/>Parquet by date/hour"]
    raw --> hdfs[(HDFS)]
    hdfs --> batch["Spark batch job<br/>every minute"]
    batch -->|per-site minute reports| hdfs
    batch --> influx
    influx --> grafana["Grafana"]
```

## What it does

| Stage | How |
|---|---|
| Ingest | Kafka 4 (KRaft, no ZooKeeper), readings keyed by device id so each device's readings stay ordered within a partition. A share of readings arrives 2-15 s late. |
| Aggregation | 10 s event-time windows per device (avg/min/max of every metric) with a 30 s watermark, in `update` mode, upserted into InfluxDB. |
| Anomaly detection | `applyInPandasWithState` keeps a detector per device in Spark's state store. Alerts go to InfluxDB and to a Kafka `alerts` topic. |
| Offline devices | A processing-time timeout on the per-device state raises an `offline` alert when a device is quiet for 30 s. |
| Self-monitoring | A `StreamingQueryListener` writes Spark's progress (rows/s, batch duration, state size) for every query; a third query records throughput and event-to-Spark latency per micro-batch. |
| Raw archive | A fourth streaming query writes every reading (with its Kafka partition and offset) to HDFS as Parquet, partitioned by event date and hour, every 30 s. Spark checkpoints live on HDFS too. |
| Batch layer | A separate Spark job wakes every minute, finds the minutes that are complete (event time at least 2 minutes old), reads only the matching hour partitions and writes a per-site report for each minute: readings, devices, completeness against the expected rate, late readings and duplicates. |
| Dashboard | Grafana, provisioned from files: throughput, latency, per-site temperature, alerts by kind, an alert log next to the ground truth, and the batch layer (stream vs batch counts, completeness, batch lag). |

### Detection

Each metric of each device keeps a fast average (alpha 0.1), a slow average
(alpha 0.002) and a noise estimate from the one-step residual against the fast
average, which keeps slow trends such as the daily cycle out of the noise.

| Alert | Rule | Catches |
|---|---|---|
| `zscore` | residual ≥ 5 noise standard deviations; a run of outliers raises one alert | spikes |
| `drift` | fast and slow averages ≥ 4 standard deviations apart, once per episode | slow calibration drift |
| `stuck` | same value 25 times in a row | frozen sensors |
| `offline` | no readings for 30 s | dropouts |

Faulty values never update the baselines, so a fault can't teach the detector
that it is normal. If outliers last 10 readings it is a change of level, not a
spike: the detector re-syncs and the drift rule takes over, and a level that
lasts 2 minutes is accepted as the new normal. Readings that arrive out of order
are left out of detection (the windowed aggregates still count them). The detector is plain Python (`src/iot_pipeline/detector.py`),
so it is unit tested and can be replayed without Kafka or Spark.

## Run it

Needs Docker with about 6 GB of memory.

```bash
make up          # or: docker compose up -d --build
```

| | |
|---|---|
| Grafana | http://localhost:3000 (dashboard opens by default; admin/admin to edit) |
| Spark UI | http://localhost:4040 (stream), http://localhost:4041 (batch) |
| HDFS NameNode UI | http://localhost:9870 |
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

Look at HDFS and query the batch reports with Spark SQL:

```bash
make hdfs-ls     # raw Parquet and report files on HDFS
make sql         # latest per-site minute reports
```

`make down` stops everything and keeps the data; `make clean` also deletes
InfluxDB data, HDFS and Spark checkpoints.

## Results

Measured on a laptop (Apple silicon, Docker VM with 4 CPUs and 6 GB), 200
devices at 5 Hz = 1,000 readings/s, after a few minutes of warm-up, 5-minute
window, using `make report`:

| | |
|---|---|
| Readings processed | 973/s (all of them; the shortfall from 1,000 is the window edges) |
| Event-to-Spark latency | p50 3.1 s, p95 5.3 s, worst batch p99 6.7 s |
| Alert latency (event to InfluxDB) | median 4.6 s, max 6.2 s |
| Spark batch duration (p95) | 1.8-2.1 s against 5-10 s triggers |
| Spark capacity per query | 3,800-6,000 rows/s, about 4-6x the load |

| Fault | Episodes | Caught | Recall | Median delay (event time) |
|---|---|---|---|---|
| spike | 49 | 49 | 100% | 0 s |
| drift | 31 | 31 | 100% | 15 s |
| stuck | 20 | 20 | 100% | 5 s |
| dropout | 24 | 24 | 100% | - |

127 alerts, 125 true: **precision 98.4%**.

The same detector replayed offline (`python -m iot_pipeline.replay --devices 60
--minutes 30`, 540,000 readings, late readings and a mid-stream start included)
gives 98-100% recall per fault kind and 97.7% precision. A shorter replay runs
in CI as a regression test.

With HDFS and the batch job running as well, the stream numbers stay the same
(p95 latency about 5.8 s), and each per-minute batch run takes about 3.7 s. The
batch counts match the stream counts minute for minute, and per-site
completeness is 90-100% (the gaps are the simulated dropouts).

### What running it for real taught me

The unit tests and the first replay all passed, and the first live run still
went wrong in three ways:

1. **Spark fell behind.** With 1 s triggers each of the three queries started a
   micro-batch every second and the fixed cost per batch used up all 4 cores
   (576 of 1,000 readings/s processed). Batch duration vs trigger interval in
   the progress metrics showed it directly. 5-10 s triggers fixed it with room
   to spare.
2. **Detection was much worse live (34% precision).** The detector started
   while some devices were already mid-fault, learnt the faulty level as
   normal, then flagged every normal reading afterwards. The fix (one alert per
   outlier run, then re-sync) is general, and the replay now starts
   mid-stream and delivers late readings so it would catch this.
3. **The clock jumped.** The Docker VM had two time sources (NTP and the
   host's clock, 37 s apart) taking turns, so event timestamps jumped back and
   forth. It showed up as 42 s latency spikes and fault episodes lasting longer
   than their readings allowed. Event-time pipelines need one steady clock.
4. **The official Hadoop image is x86 only.** On an ARM laptop it ran under
   emulation and the NameNode took over 10 minutes to start. Hadoop is pure
   Java, so the project builds its own small image from a JRE and the release
   tarball, which starts in seconds on either architecture.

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
  schedule.py     which minutes the batch job should process
  batch_job.py    per-minute batch job over the HDFS archive
docker/           Spark, simulator and Hadoop images
hadoop/           HDFS configuration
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
  aggregates cannot hold back alerts. Triggers are 5 s (pipeline, anomalies) and
  10 s (aggregates); shorter ones cost more in per-batch overhead than they save
  in latency at this load.
- **InfluxDB writes happen on the driver** in `foreachBatch`. Aggregates and
  alerts are small after Spark has reduced them, and it keeps the InfluxDB client
  out of the executors. Raw readings go to HDFS, not InfluxDB.
- **Batch over the archive, not over Kafka**: the batch job only trusts a
  minute once its event time is 2 minutes old (longer than the latest a reading
  arrives), reads only that hour's partitions, and overwrites the minute's
  partition, so re-running a minute is safe. A small state file on HDFS records
  the last minute done, so a restart carries on where it stopped and catches up
  at most an hour at a time.
- **Stream vs batch** is a cross-check: two independent paths count the same
  readings. If they disagree, either the stream dropped data or the archive is
  incomplete.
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
