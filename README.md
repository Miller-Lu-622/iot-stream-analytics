# IoT stream analytics

A real-time sensor analytics pipeline: simulated IoT devices publish to **Kafka**
(or, at sites without a direct connection, a gateway uploads a file a minute to
**HDFS**),
**Spark Structured Streaming** aggregates the readings and detects anomalies per
device, results land in **InfluxDB**, and **Grafana** shows the fleet, the alerts
and the pipeline's own health. Every raw reading is also appended to an
**Apache Iceberg** table on **HDFS**, where a **Spark batch job** checks each
minute of data independently of the stream, keeps per-minute and per-hour
rollups up to date with `MERGE INTO`, and maintains the table (compaction,
snapshot expiry, retention) and **learns the detector's parameters per device
type** from that history, which the stream picks up through a stream-static
join; the stream also compares devices across each site to catch a metric
moving at a whole site at once. Both Spark jobs run on a small **Spark standalone cluster** (a
master and two workers), so executors, shuffles and lost workers are real. One
`docker compose up` starts all of it.

The simulator labels every fault it injects, so detection quality is measured
(precision, recall, detection delay), not just eyeballed.

![Grafana dashboard](docs/dashboard.png)

```mermaid
flowchart LR
    sim["Device simulator<br/>200 devices x 5 Hz<br/>labelled faults"] -->|sensor-readings| kafka[(Kafka)]
    sim -->|"2 of 8 sites: gateway,<br/>1 file / minute (WebHDFS)"| landing[(HDFS landing)]
    landing --> bridge["files_to_kafka<br/>Spark file stream"] --> kafka
    kafka --> agg & det & pipe
    subgraph spark [Spark Structured Streaming on a standalone cluster: 1 master, 2 workers]
        agg["10 s windows<br/>watermark 30 s"]
        det["per-device state<br/>applyInPandasWithState"]
        pipe["throughput and<br/>latency per batch"]
    end
    agg --> influx[(InfluxDB)]
    det --> influx
    det -->|alerts| kafka
    pipe --> influx
    kafka --> raw["raw_to_lake<br/>append every 30 s"]
    raw --> lake[("Iceberg on HDFS<br/>readings, by hour")]
    lake --> batch["Spark batch job<br/>every minute"]
    batch -->|"MERGE: site_minute, site_hour<br/>compact, expire, retain"| lake
    batch --> influx
    influx --> grafana["Grafana"]
```

## What it does

| Stage | How |
|---|---|
| Ingest | Kafka 4 (KRaft, no ZooKeeper), readings keyed by device id so each device's readings stay ordered within a partition. A share of readings arrives 2-15 s late. |
| Gateway files | Two of the eight sites have no direct Kafka connection: a gateway on site uploads one JSON-lines file per minute to an HDFS landing directory through WebHDFS, writing a hidden temporary file and renaming it into place (atomic in HDFS) so Spark never reads half a file. One Spark file-stream query (`files_to_kafka`) publishes the readings to the same Kafka topic, tagged `source=file`, and archives each file once read. Everything downstream reads Kafka only. |
| Aggregation | 10 s event-time windows per device (avg/min/max of every metric) with a 30 s watermark, in `update` mode, upserted into InfluxDB. |
| Anomaly detection | `applyInPandasWithState` keeps a detector per device in Spark's state store. Alerts go to InfluxDB and to a Kafka `alerts` topic. |
| Offline devices | A processing-time timeout on the per-device state raises an `offline` alert when a device is quiet for 30 s. |
| Self-monitoring | A `StreamingQueryListener` writes Spark's progress (rows/s, batch duration, state size) for every query; a third query records throughput and event-to-Spark latency per micro-batch. |
| Lake | A fourth streaming query appends every reading (with its Kafka partition and offset) to the Iceberg table `lake.iot.readings` on HDFS every 30 s, with hidden partitioning by hour of event time. Each append is one snapshot, so the table can be read as of any recent moment (`FOR TIMESTAMP AS OF`). Spark checkpoints live on HDFS too. |
| Batch layer | A separate Spark job wakes every minute, finds the minutes that are complete (event time at least 2 minutes old), reads them with an event-time filter (Iceberg prunes the hour partitions) and computes a per-site report for each minute: readings, devices, completeness against the expected rate, late readings and duplicates. Reports are upserted into `lake.iot.site_minute` and rolled up into `lake.iot.site_hour` with `MERGE INTO`, so re-running a minute changes nothing. |
| Learned parameters | Every 15 minutes the batch job runs the last 15 minutes of readings through the detector, per device type and metric, and works out the spike threshold, the stuck limit and the noise floor (no fault labels used). They are overwritten into `lake.iot.detector_params`; the stream joins that table onto every reading, re-read on every micro-batch, so new parameters apply without a restart. See [Learned parameters](#learned-parameters). |
| Lake upkeep | Every 10 minutes the batch job compacts the small files of closed hours (`rewrite_data_files`), deletes readings older than 6 hours, and expires snapshots older than 30 minutes, keeping the last 5. |
| Pipeline checks | The pipeline watches itself: a query whose batches take longer than its trigger, device clocks that are off, a high share of late readings, sites sending too little data (batch layer), and whole sites going offline. Many `offline` alerts from one site are rolled up into one `site_outage` alert. See [Pipeline checks](#pipeline-checks). |
| Spark cluster | A standalone master and two workers (3 cores each). The stream job gets two 2-core executors, one per worker. The per-minute batch job runs in its own driver (`local[1]`): it is busy about 4-12 s a minute, which does not pay for an executor JVM in an 8 GB stack (`BATCH_MASTER=spark://spark-master:7077` sends it to the cluster). State and checkpoints are on HDFS, so any executor can pick up any partition. A driver thread reads Spark's REST API every 30 s for executor memory, GC share and failed tasks, and the master's status for live workers. A query that fails is restarted from its checkpoint by the driver; the others keep running. |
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

### Learned parameters

One threshold does not fit every sensor. The simulator gives two device types
quirks that real sensors have, both normal and never labelled as faults:

- freezer thermometers report in 0.25 degree steps, so a steady temperature
  repeats itself, sometimes more than 25 times: `stuck` false alarms;
- pumps have mechanical knocks, one vibration reading 4.5-6.5 noise standard
  deviations out now and then: `zscore` false alarms.

`tuning.py` learns, per device type and metric, from recent history:

| Parameter | Learned as | Default |
|---|---|---|
| spike threshold | the detector's own z scores over the history; scores of 8 and up are taken as anomalies and left out; 1.25 x the 99.99th percentile of the rest, within [5, 9] | 5 |
| stuck after | 2 x the 99.9th percentile of runs of equal readings, at least 25 | 25 |
| noise floor | half the noise scale (MAD of one-step changes) or half the sensor's resolution (smallest step between readings), whichever is larger | per metric |

No fault labels are used, because production has none. Faults are rare enough
that the percentiles sit below them. Each device's statistics are computed
with `applyInPandas`, and keep only their largest values, so the per-type
percentiles are exact over all devices without collecting the readings. The
same pandas code runs in the offline replay.

Learned on the live system: Gaussian metrics stay at 5.1-5.3, pump vibration
goes to 7.6, the freezer thermometer gets `stuck` after 44 equal readings
instead of 25 and a noise floor of half a step.

### Site events

Some problems hit a whole site at once: a cooling failure warms every device,
a voltage sag lowers every device's power draw. The simulator now and then
moves one metric of every device at one site together by 4 noise standard
deviations (each device's own): a 60 s ramp, 90 s at full shift, a 60 s ramp
back. Each device's own detector compares a fast with a slow average and
waits for a gap of 4; this event opens a gap of about 3, so most devices
never flag it on their own.

Across the site it is plain. Every batch, each device's detector also reports
its current gap (fast minus slow average, in its own noise standard
deviations). The stream driver keeps the latest gap of every device and takes
the median per (site, metric). One device's gap wanders; the median of 25
barely moves unless something moves them all.

| Step | Rule |
|---|---|
| baseline | the site median's own slow average (5-minute time constant), frozen while an event is open, so slow swings that many devices share are not events |
| fire | median at least 1.75 off the baseline for two batches, from at least 5 devices |
| resolve | under 1.0 off the baseline for a minute: a gap swings through zero to the other side as the event ramps back, and that must not end it and open another |
| fold | while open, device `zscore` and `drift` alerts for that site and metric are stored but not sent to the Kafka `alerts` topic |

Gateway devices report once a minute, so their last gap counts for 150 s
instead of 30 s.




Device alerts say a sensor looks wrong. These say the pipeline, or a whole
site, looks wrong, which needs a different person and a different fix. They are
written to InfluxDB as `ops_alerts` and shown in their own dashboard row
(`src/iot_pipeline/checks.py`, plain Python and unit tested).

| Check | Rule | Fed by |
|---|---|---|
| `query_lagging` | a query's batch time / trigger interval > 1 for 3 batches in a row | Spark progress listener |
| `clock_offset` | a device's median (Kafka time - event time) beyond ±5 s for 2 batches | pipeline query |
| `late_data` | more than 5% of readings arrive over 2 s after their event time, 2 batches in a row | pipeline query |
| `low_completeness` | a site delivered under 80% of the readings its devices should have sent in a minute | batch job on HDFS |
| `site_outage` | within 60 s, at least 5 devices and 30% of a site's devices went offline | anomalies query |
| `site_event` | one metric moved at most of a site's devices at once (see [Site events](#site-events)) | anomalies query |
| `worker_down` | fewer live Spark workers than in the last 10 minutes | master status, every 30 s |
| `task_failures` | Spark tasks failed since the last look | executor metrics, every 30 s |
| `query_restarted` | a streaming query failed and the driver restarted it from its checkpoint | stream driver |

Every check fires once and resolves once instead of repeating every batch.
While a site outage is open, the per-device `offline` alerts that follow are
still stored but not sent to the Kafka `alerts` topic: a consumer gets one
alert for the site rather than 25. The outage resolves when 80% of the site's
devices report again.

The simulator takes a random site offline for 60-120 s about every 10 minutes
(`SITE_OUTAGE_EVERY_MINUTES`), and can run some device clocks off
(`CLOCK_OFFSET_DEVICES=2 CLOCK_OFFSET_SECONDS=-40`), so these checks are
measured against ground truth like the detector is.

## Run it

Needs Docker with about 6 GB of memory.

```bash
make up          # or: docker compose up -d --build
```

| | |
|---|---|
| Grafana | http://localhost:3000 (dashboard opens by default; admin/admin to edit) |
| Spark UI | http://localhost:4040 (stream), http://localhost:4041 (batch) |
| Spark master / workers | http://localhost:8080, :8081, :8082 |
| HDFS NameNode UI | http://localhost:9870 (gateway files: `/iot/landing`, then `/iot/landed`) |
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

Look at HDFS and query the lake with Spark SQL:

```bash
make hdfs-ls     # the lake's tables, gateway files and checkpoints on HDFS
make sql         # latest per-site minute reports (lake.iot.site_minute)
make lake        # snapshots, files per hour, and a query as of 5 minutes ago
```

`make down` stops everything and keeps the data; `make clean` also deletes
InfluxDB data, HDFS (the lake included) and Spark checkpoints.

## Results

Measured on a laptop (Apple silicon, Docker VM with 4 CPUs and 7 GB), 200
devices at 5 Hz = 1,000 readings/s, Spark in local mode (one process), with the HDFS archive, the batch job and
the pipeline checks all running, a 20-minute window after warm-up, using
`make report`:

| | |
|---|---|
| Readings processed | 965/s (all of them, minus a site that was down for 2 minutes) |
| Event-to-Spark latency | p50 3.8 s, p95 6.0 s, worst batch p99 9.2 s |
| Alert latency (event to InfluxDB) | median 4.5 s, max 8.3 s |
| Spark batch duration (p95) | 3.2-5.2 s against 5-10 s triggers |
| Headroom | at 5,000 readings/s the pipeline query lagged its trigger once, for 8 s |

| Fault | Episodes | Caught | Recall | Median delay (event time) |
|---|---|---|---|---|
| spike | 217 | 214 | 98.6% | 0 s |
| drift | 132 | 132 | 100% | 18 s |
| stuck | 93 | 93 | 100% | 5 s |
| dropout | 80 | 80 | 100% | - |
| outage (per device) | 25 | 25 | 100% | - |

571 device alerts, 555 true: **precision 97.2%**. The site outage in the window
was caught as one `site_outage` alert 35 s after the site went quiet; the 25
per-device `offline` alerts behind it were kept off the alerts topic, and the
batch layer flagged the site's minute at 4% completeness. Running two device
clocks 40 s slow raised `clock_offset` for exactly those two devices.

The same detector replayed offline (`python -m iot_pipeline.replay --devices 60
--minutes 30`, 540,000 readings, late readings and a mid-stream start included)
gives 98-100% recall per fault kind and 97.7% precision. A shorter replay runs
in CI as a regression test.

Each per-minute batch run over HDFS takes about 4 s. The batch counts match
the stream counts minute for minute, and per-site completeness is 90-100%
outside outages (the gaps are the simulated dropouts).

On the Spark cluster (same load, 20 minutes, 0 executors lost): recall
98.5-100% per fault kind, precision 96.9%, event-to-Spark p95 6.5 s, alert
latency median 5.3 s.

**With gateway files** (2 of 8 sites, 25% of readings, cluster, 20 minutes,
no executor or driver lost): recall 99.5-100% per fault kind, including
dropouts at gateway sites, precision 97.5%. Devices on Kafka keep p95
event-to-Spark latency at 6.5 s. Gateway readings wait 31 s on average for
their file to be cut and uploaded and reach Spark after 47 s (p95 74 s); their
alerts arrive after about 50 s. That is the price of a file a minute, and why
the gateway path has its own watermark and offline rules. The laptop is near
its limit here: the 7 GB VM runs with under 200 MB to spare.

**With the Iceberg lake** (everything above plus the lake, 8 GB VM, 36
minutes, no executor or driver lost, no process killed): recall 100% for every
fault kind, precision 97.6%, Kafka event-to-Spark p95 6.3 s, alert latency
median 5.2 s. The stream adds a 30-second snapshot to `readings`; by the end
of an hour that is about 63 small files. The first upkeep after the hour
closed rewrote those 63 files into 1 in 18 s, while the stream kept
appending. Upkeep runs inside the hour (nothing to compact yet) take 2-9 s.
The VM keeps about 800 MB free.

**Learned vs fixed parameters** (same system and load, the sensor quirks
on, two 20-minute windows; the stream restarted between them with
`DETECTOR_PARAMS=fixed`, then `learned`):

| | Fixed | Learned |
|---|---|---|
| False alerts | 126 | 24 |
| Precision | 82.1% | 95.7% |
| Recall: spike / drift / stuck / dropout | 98.3 / 94.7 / 100 / 100% | 97.5 / 96.1 / 100 / 100% |
| Largest false-alarm sources | freezer temperature `stuck` 65, pump vibration `zscore` 51 | pump vibration `zscore` 14 |

Learning takes 16-19 s per run in the batch job's single core. The offline
replay (120 devices, 30 minutes) shows the same: precision 81.7% to 96.6%,
with spike recall 96.3% to 94.9%. Spikes of 8-15 noise standard deviations on
the 0.25-degree freezer thermometer are only 3-6 steps of its own
variability, and a slightly higher threshold there misses some of them: a
coarse sensor hides small faults whatever the threshold.

**Site events** (learned parameters, site events every 2.5 minutes, 46
minutes, nothing killed or restarted): 14 of 15 site events caught and all
13 `site_event` alerts true; 75 device alerts folded into them. On the six
Kafka sites an event is reported 41-61 s after it starts, about 1.75 standard
deviations into its 60 s ramp. On the two gateway sites it took 114-290 s,
and one was missed: their readings arrive a minute at a time and 50 s late.
Device detection over the last 25 minutes: recall 96-100% per fault kind,
precision 95.3%. Spark lagged its triggers at times in this run (22
`query_lagging` alerts, p99 latency up to 22 s): the laptop was swapping.

**Losing a worker.** With the stream running, one of the two workers was
killed for 2.5 minutes. Its executors were gone at once; `worker_down` fired
22 s later. The stream kept going on the other worker's executor (2 cores
instead of 4) with p95 latency unchanged at 6.3 s and every fault kind still
caught, and got its 4 cores back when the worker returned.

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
5. **Gaps confuse a detector.** After a site came back from a 2-minute outage
   its temperatures had moved with the daily cycle, and the detector compared
   them with the level from before the gap: a burst of false drift alerts
   (precision fell to 94.5%). After a silence of over 30 s the detector now
   takes the first value back as the level and keeps its noise estimate.
6. **The first cluster run ran out of memory.** Moving to a master, two
   workers and four executors added about 1 GB, and the 7 GB VM's kernel
   killed executors 15 times in 20 minutes. Each lost executor took its shuffle
   files with it, the next stage failed to fetch them, a query failed, and
   the whole driver exited and restarted, so every query stalled for minutes.
   Two fixes: an explicit heap for every JVM (above), and a driver that
   restarts only the failed query from its checkpoint.
7. **Adding gateway files ran the VM out of memory again**, this time
   killing the drivers. One aggregation query with a longer watermark
   replaced the two per-source ones, and smaller driver and Kafka heaps
   brought it back under budget.
8. **Snapshot expiry hung, silently.** The batch job stopped logging right
   at its first lake upkeep. A thread dump showed the driver inside Iceberg's
   `expire_snapshots` procedure, waiting on a Spark stage; Spark's REST API
   showed that stage with 6 of 11 tasks never launched while the only core sat
   idle, and no error anywhere. The procedure lists unreferenced files with a
   Spark job; the tables' metadata is small, so the job now expires snapshots
   with Iceberg's table API in the driver instead. Adding the lake also took
   the 7 GB VM past its limit (one executor killed), so the VM went to 8 GB.
9. **A learned threshold first missed spikes.** The first version took the
   residual against a moving mean of the last ten readings. After a drift
   snaps back, that mean still holds drifted values for ten readings, so one
   event gave a run of 7-12 sigma residuals, enough to push Gaussian
   metrics' thresholds to 7-9 and lose spikes. Scoring the history with the
   detector itself, which is what the threshold is compared against, fixed it.
10. **Learned parameters stopped arriving.** From a clean start the stream
   kept using the defaults although the batch job had written parameters.
   Iceberg's Spark catalog caches loaded tables, and the stream's join kept
   reading the table as it was when cached. A small test showed it: an empty
   table picked up its first insert but not the next overwrite. Turning the
   catalog cache off (`cache-enabled false` in `spark-defaults.conf`) made
   every new snapshot apply within one trigger. The earlier comparison had
   restarted the stream after parameters existed, which hid the problem.
11. **A silence you can't time.** Gateway devices deliver a file a minute, so
   "no data for 30 s" is normal for them, and with a 3-minute limit their
   45-90 s dropouts went unnoticed (72% dropout recall). Their silences are
   now read from the data itself: when the next file shows a gap of over 30 s
   in event time, an `offline` alert is raised for the start of the gap, after
   the fact but complete (98.7%).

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
  batch_job.py    per-minute batch job over the lake: reports, rollups, upkeep
  lake.py         Iceberg tables on HDFS: DDL, MERGE rollups, compaction, expiry
  tuning.py       detector parameters per device type, learned from history
  checks.py       checks on the pipeline itself, site roll-up
  spark_metrics.py executor and worker metrics from Spark's REST API
  gateway.py      site gateways: a file a minute to HDFS through WebHDFS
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

`make test-spark` runs the same tests inside the Spark image, which adds the
ones that need Spark itself (the batch job's per-minute report, and the lake:
compaction, retention, snapshot expiry, and MERGE re-runs changing nothing).

CI runs ruff, the tests (including the replay regression test) and builds the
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
- **Files go into Kafka, not into every query.** Spark's file source can
  archive files once a query has committed them, but if several queries read
  the same directory, the first one to finish moves files the others have not
  read yet. So one query reads the landing directory and republishes to Kafka,
  and the existing queries stay as they were.
- **Late by design is not late.** A gateway file holds up to a minute of
  readings, so its readings reach Spark 30-75 s after their event time. The
  window aggregation's watermark is 3 minutes when gateway files are on, so
  they are not dropped as late. In update mode a watermark only decides how
  long window state is kept, not when results come out, so the Kafka
  readings' windows are not delayed; the cost is three minutes of window
  state. (A first version ran a second aggregation query just for files; one
  query with the longer watermark does the same for less memory and CPU.)
  Gateway devices also get a 3-minute offline limit instead of 30 s, and the
  clock and late-data checks only look at readings sent straight to Kafka.
- **Batch over the lake, not over Kafka**: the batch job only trusts a
  minute once its event time is 2 minutes old (longer than the latest a reading
  arrives), reads only that hour's partitions, and merges the minute's rows on
  (site, minute), so re-running a minute is safe. A small state file on HDFS records
  the last minute done, so a restart carries on where it stopped and catches up
  at most an hour at a time.
- **Site events in the driver, from the detector's own state.** The level
  gaps come out of the per-device state the detector keeps anyway, so the
  site check needs no second pass over the readings and no state of its own
  in Spark: a few hundred numbers per batch, compared in the driver like the
  site outage roll-up.
- **Parameters through a stream-static join**, not baked into the stream
  job: the detector function stays the same, the parameters arrive as columns
  on each reading, and Spark re-reads the static side for every micro-batch,
  so a new snapshot of the parameter table applies within one trigger and the
  stream never restarts. The detector's state does not store parameters, so
  a change applies to devices mid-stream.
- **Why Iceberg rather than Parquet directories.** With plain Parquet the
  batch job had to know the directory layout (`date=/hour=`), and re-running a
  minute meant overwriting a whole partition. An Iceberg table hides the
  layout (a filter on `event_time` is enough), commits are atomic snapshots,
  and `MERGE INTO` updates just the rows of a minute. The cost is upkeep: a
  stream that commits every 30 s makes small files and many snapshots, so the
  batch job compacts closed hours (never the hour the stream is writing to, so
  the two never conflict) and expires old snapshots.
- **Stream vs batch** is a cross-check: two independent paths count the same
  readings. If they disagree, either the stream dropped data or the archive is
  incomplete.
- **Update mode for windows**: a window's row is rewritten as late readings
  arrive until the watermark passes; InfluxDB overwrites a point with the same
  tags and timestamp, so the sink is idempotent.
- **Exactly-once** holds for Spark state (checkpointed); the InfluxDB sink is
  idempotent, and the Kafka alert sink is at-least-once, so a consumer should
  de-duplicate on `(device_id, event_ms, kind, metric)`.
- **A cluster on one laptop is not faster.** Both workers share the same 4
  CPUs, and executors now exchange shuffle data over the network, so batches
  take about 1.5x as long as in local mode. The cluster is there for what it
  makes real: executors on other machines, lost workers, and resource limits per
  application (`--total-executor-cores`). `SPARK_MASTER=local[*]` still runs everything in
  one process.
- **Memory is budgeted**, because the whole stack has 8 GB: every JVM has an
  explicit heap (Kafka 256 MB, HDFS daemons 256 MB, Spark daemons 256 MB,
  executors 512 MB), and the batch job runs without executors of its own. Executors spend about 3% of task time in GC (9% at worst).

## License

MIT
