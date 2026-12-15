"""Site gateways that deliver readings as files instead of messages.

Some sites have no direct Kafka connection: a gateway on site collects its
devices' readings and uploads one JSON-lines file per minute to an HDFS
landing directory, where the stream job picks it up (``stream_job.py``,
``files_to_kafka``).

Each file is written under a hidden name (``.name.tmp``, which Spark's file
source ignores) and then renamed into place. A rename is atomic in HDFS, so
Spark never sees half a file.

Uploads go through WebHDFS (HTTP), so the simulator needs no Hadoop client.
"""
from __future__ import annotations

import json
import logging
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger("gateway")

MINUTE_MS = 60_000


class WebHdfs:
    """The three WebHDFS calls the gateway needs."""

    def __init__(self, url: str, user: str = "gateway", timeout: float = 10.0):
        self.url = url.rstrip("/")
        self.user = user
        self.timeout = timeout

    def _op(self, path: str, op: str, **params) -> str:
        query = urllib.parse.urlencode({"op": op, "user.name": self.user, **params})
        return f"{self.url}/webhdfs/v1{urllib.parse.quote(path)}?{query}"

    def _put(self, url: str, data: bytes | None = None) -> bytes:
        req = urllib.request.Request(url, data=data or b"", method="PUT")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310 - internal endpoint
            return resp.read()

    def create(self, path: str, data: bytes) -> None:
        # The NameNode answers with a redirect to a DataNode, which takes the bytes.
        # urllib does not follow redirects for PUT, so do it by hand.
        try:
            self._put(self._op(path, "CREATE", overwrite="true"))
            raise RuntimeError("expected a redirect to a DataNode")
        except urllib.error.HTTPError as err:
            if err.code != 307:
                raise
            location = err.headers["Location"]
        self._put(location, data)

    def rename(self, src: str, dst: str) -> None:
        answer = json.loads(self._put(self._op(src, "RENAME", destination=dst)))
        if not answer.get("boolean"):
            raise RuntimeError(f"rename {src} -> {dst} refused")


def _minute_name(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H-%M")


class FileGateway:
    """Buffers the readings of ``sites`` and hands out one file per site per
    minute of arrival time."""

    def __init__(self, sites: set[str], every_ms: int = MINUTE_MS):
        self.sites = sites
        self.every_ms = every_ms
        self.window_start: int | None = None
        self.buffers: dict[str, list[bytes]] = {}

    def add(self, reading: dict, now_ms: int) -> bool:
        """Take the reading if its site sends files; False means send it to Kafka."""
        if reading["site"] not in self.sites:
            return False
        if self.window_start is None:
            self.window_start = now_ms // self.every_ms * self.every_ms
        self.buffers.setdefault(reading["site"], []).append(json.dumps(reading, separators=(",", ":")).encode())
        return True

    def due(self, now_ms: int) -> list[tuple[str, bytes]]:
        """Files for every window that has closed by ``now_ms``: (file name, contents)."""
        if self.window_start is None or now_ms < self.window_start + self.every_ms:
            return []
        name = _minute_name(self.window_start)
        files = [(f"{site}-{name}.jsonl", b"\n".join(lines) + b"\n")
                 for site, lines in sorted(self.buffers.items()) if lines]
        self.buffers = {}
        self.window_start = now_ms // self.every_ms * self.every_ms
        return files


class FileSender(threading.Thread):
    """Uploads files in the background so the simulator's clock never waits on HDFS."""

    def __init__(self, hdfs: WebHdfs, landing_dir: str, retries: int = 5):
        super().__init__(name="gateway-upload", daemon=True)
        self.hdfs = hdfs
        self.landing_dir = landing_dir.rstrip("/")
        self.retries = retries
        self.queue: queue.Queue[tuple[str, bytes]] = queue.Queue()
        self.uploaded = 0

    def run(self) -> None:
        while True:
            name, data = self.queue.get()
            tmp, final = f"{self.landing_dir}/.{name}.tmp", f"{self.landing_dir}/{name}"
            for attempt in range(1, self.retries + 1):
                try:
                    self.hdfs.create(tmp, data)
                    self.hdfs.rename(tmp, final)
                    self.uploaded += 1
                    log.info("uploaded %s (%d bytes)", final, len(data))
                    break
                except Exception as exc:
                    log.warning("upload of %s failed (attempt %d): %s", name, attempt, exc)
                    time.sleep(min(30, 2 ** attempt))
            else:
                log.error("gave up on %s", name)
