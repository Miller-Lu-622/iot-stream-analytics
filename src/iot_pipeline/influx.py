"""Thin InfluxDB 2 writer used from Spark's driver (foreachBatch and the progress listener)."""
from __future__ import annotations

import logging
from collections.abc import Iterable

from influxdb_client import InfluxDBClient, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

log = logging.getLogger(__name__)


class InfluxSink:
    def __init__(self, url: str, token: str, org: str, bucket: str, chunk: int = 5000):
        self.org, self.bucket, self.chunk = org, bucket, chunk
        self._client = InfluxDBClient(url=url, token=token, org=org, timeout=30_000)
        self._write = self._client.write_api(write_options=SYNCHRONOUS)

    def write(self, lines: Iterable[str | None]) -> int:
        batch = [line for line in lines if line]
        for start in range(0, len(batch), self.chunk):
            self._write.write(
                bucket=self.bucket,
                org=self.org,
                record=batch[start:start + self.chunk],
                write_precision=WritePrecision.MS,
            )
        return len(batch)

    def close(self) -> None:
        self._client.close()
