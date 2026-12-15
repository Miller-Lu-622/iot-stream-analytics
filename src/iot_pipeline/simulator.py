"""Publish simulated sensor readings to Kafka at a fixed rate.

``DEVICES x RATE_HZ`` readings per second, keyed by device id so each device's
readings stay in order within a partition. Sites listed in ``FILE_SITES`` go
through a gateway instead, which uploads a file per minute to HDFS
(``gateway.py``). A small share of readings is held
back for 2-15 s before sending, to exercise the streaming job's watermark.

    python -m iot_pipeline.simulator
"""
from __future__ import annotations

import heapq
import json
import logging
import random
import signal
import time

from confluent_kafka import Producer

from iot_pipeline.config import SimulatorConfig
from iot_pipeline.devices import FaultConfig, SiteEvents, SiteOutages, build_fleet
from iot_pipeline.gateway import FileGateway, FileSender, WebHdfs

log = logging.getLogger("simulator")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    cfg = SimulatorConfig()
    fleet = build_fleet(cfg.devices, cfg.sites, seed=cfg.seed, faults=FaultConfig(rate=cfg.fault_rate))
    outages = SiteOutages(fleet, cfg.site_outage_every_minutes, seed=cfg.seed + 2)
    events = SiteEvents(fleet, cfg.site_event_every_minutes, seed=cfg.seed + 3)
    for device in fleet[-cfg.clock_offset_devices:] if cfg.clock_offset_devices > 0 else []:
        device.clock_offset_ms = int(cfg.clock_offset_seconds * 1000)
        log.info("%s clock off by %+.0fs", device.device_id, cfg.clock_offset_seconds)
    producer = Producer(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "linger.ms": 20,
            "batch.size": 262144,
            "compression.type": "lz4",
            "acks": "1",
            "queue.buffering.max.messages": 1_000_000,
        }
    )
    rng = random.Random(cfg.seed + 1)
    file_sites = {s.strip() for s in cfg.file_sites.split(",") if s.strip()}
    gateway = FileGateway(file_sites) if file_sites else None
    sender = None
    if gateway:
        sender = FileSender(WebHdfs(cfg.webhdfs_url), cfg.landing_dir)
        sender.start()
        log.info("sites %s upload a file a minute to %s", sorted(file_sites), cfg.landing_dir)
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def send(key: bytes, value: bytes) -> None:
        while True:
            try:
                producer.produce(cfg.topic, value=value, key=key)
                return
            except BufferError:
                producer.poll(0.05)

    interval = 1.0 / cfg.rate_hz
    delayed: list[tuple[float, int, bytes, bytes]] = []
    tie = 0
    sent = faulty = late = 0
    window_start = time.monotonic()
    next_tick = time.monotonic()
    log.info("publishing %d devices x %.1f Hz = %.0f readings/s to %s",
             cfg.devices, cfg.rate_hz, cfg.devices * cfg.rate_hz, cfg.topic)

    while not stopping:
        now_ms = int(time.time() * 1000)
        mono = time.monotonic()
        down = outages.tick(now_ms, interval * 1000)
        if down:
            log.info("site outage: %s until %d", down, outages.down_until[down])
        started = events.tick(now_ms, interval * 1000)
        if started:
            log.info("site event: %s %s %+.0f sd", *started)
        for device in fleet:
            reading = device.reading(now_ms)
            if reading is None:
                continue
            if gateway and gateway.add(reading, now_ms):
                continue
            key = device.device_id.encode()
            value = json.dumps(reading, separators=(",", ":")).encode()
            if reading["fault"]:
                faulty += 1
            if rng.random() < cfg.late_fraction:
                tie += 1
                heapq.heappush(delayed, (mono + rng.uniform(2.0, 15.0), tie, key, value))
                late += 1
                continue
            send(key, value)
            sent += 1
        while delayed and delayed[0][0] <= mono:
            _, _, key, value = heapq.heappop(delayed)
            send(key, value)
            sent += 1
        producer.poll(0)
        if gateway:
            for item in gateway.due(now_ms):
                sender.queue.put(item)

        elapsed = mono - window_start
        if elapsed >= cfg.stats_every_s:
            log.info("sent %.0f/s (faulty %d, delayed %d, queued %d)", sent / elapsed, faulty, late, len(producer))
            sent = faulty = late = 0
            window_start = mono

        next_tick += interval
        pause = next_tick - time.monotonic()
        if pause > 0:
            time.sleep(pause)
        elif pause < -1.0:
            log.warning("lagging by %.1fs; lower DEVICES or RATE_HZ", -pause)
            next_tick = time.monotonic()

    log.info("flushing")
    producer.flush(10)


if __name__ == "__main__":
    main()
