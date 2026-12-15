"""Executor and worker metrics from Spark's own REST endpoints.

The streaming driver polls, every ``SPARK_METRICS_SECONDS``:

* its application's executors (``/api/v1/applications/<id>/allexecutors`` on
  the driver UI): memory in use, tasks running / done / failed, and the share
  of task time spent in garbage collection since the last poll;
* the standalone master's status page (``/json/``): workers alive, cores and
  memory in use.

Both are turned into InfluxDB lines (``spark_executors``, ``spark_standalone``)
and fed to ``checks.ClusterChecks``. The parsing is plain functions so it is
tested against recorded responses, without a cluster.
"""
from __future__ import annotations

import json
import logging
import threading
import time
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass

from iot_pipeline.checks import ClusterChecks, OpsAlert
from iot_pipeline.lineproto import to_line

log = logging.getLogger("spark_metrics")


@dataclass
class _Totals:
    gc_ms: int
    task_ms: int
    failed: int


def executor_lines(executors: list[dict], previous: dict[str, _Totals], ts_ms: int) -> tuple[list[str], int]:
    """Lines for the executors (not the driver), updating ``previous`` in place.
    Returns the lines and how many tasks failed since the last call."""
    lines, new_failures = [], 0
    for e in executors:
        if e.get("id") == "driver":
            continue
        eid = str(e["id"])
        now = _Totals(int(e.get("totalGCTime", 0)), int(e.get("totalDuration", 0)), int(e.get("failedTasks", 0)))
        before = previous.get(eid)
        fields = {
            "active": bool(e.get("isActive", True)),
            "memory_used": int(e.get("memoryUsed", 0)),
            "memory_max": int(e.get("maxMemory", 0)),
            "tasks_running": int(e.get("activeTasks", 0)),
            "tasks_done": int(e.get("completedTasks", 0)),
            "tasks_failed": now.failed,
            "shuffle_read_bytes": int(e.get("totalShuffleRead", 0)),
            "shuffle_write_bytes": int(e.get("totalShuffleWrite", 0)),
        }
        if before is not None:
            task_delta = now.task_ms - before.task_ms
            if task_delta > 0:
                fields["gc_time_share"] = round((now.gc_ms - before.gc_ms) / task_delta, 4)
            new_failures += max(0, now.failed - before.failed)
        previous[eid] = now
        host = str(e.get("hostPort", "")).split(":")[0]
        lines.append(to_line("spark_executors", {"executor": eid, "host": host}, fields, ts_ms))
    return lines, new_failures


def worker_line(master: dict, ts_ms: int) -> tuple[str, int]:
    """One line from the standalone master's /json/ page, and the workers alive."""
    workers = master.get("workers", [])
    alive = sum(1 for w in workers if w.get("state") == "ALIVE")
    fields = {
        "workers_alive": alive,
        "workers_known": len(workers),
        "cores": int(master.get("cores", 0)),
        "cores_busy": int(master.get("coresused", 0)),
        "memory_mb": int(master.get("memory", 0)),
        "memory_used_mb": int(master.get("memoryused", 0)),
        "apps_running": len(master.get("activeapps", [])),
    }
    return to_line("spark_standalone", {}, fields, ts_ms), alive


def _get_json(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - fixed internal URLs
        return json.loads(resp.read())


class MetricsPoller(threading.Thread):
    """Daemon thread on the driver. ``write`` receives InfluxDB lines plus the
    ops-alert lines for any check that changed."""

    def __init__(
        self,
        running_app: str,
        driver_ui: str,
        master_ui: str | None,
        checks: ClusterChecks,
        write: Callable[[list[str], list[OpsAlert]], None],
        every_s: float = 30.0,
    ):
        super().__init__(name="spark-metrics", daemon=True)
        self.executors_url = f"{driver_ui}/api/v1/applications/{running_app}/allexecutors"
        self.status_url = f"{master_ui}/json/" if master_ui else None
        self.checks = checks
        self.write = write
        self.every_s = every_s
        self.previous: dict[str, _Totals] = {}

    def poll_once(self) -> None:
        ts_ms = int(time.time() * 1000)
        lines, alerts = [], []
        try:
            exec_lines, failures = executor_lines(_get_json(self.executors_url), self.previous, ts_ms)
            lines += exec_lines
            alerts += self.checks.task_failures(failures, ts_ms)
        except Exception as exc:  # the UI can be briefly unavailable; try again next time
            log.debug("executor metrics unavailable: %s", exc)
        if self.status_url:
            try:
                line, alive = worker_line(_get_json(self.status_url), ts_ms)
                lines.append(line)
                alerts += self.checks.workers(alive, ts_ms)
            except Exception as exc:
                log.warning("master status unavailable: %s", exc)
        if lines or alerts:
            self.write(lines, alerts)

    def run(self) -> None:
        while True:
            started = time.time()
            try:
                self.poll_once()
            except Exception:  # never let monitoring take the job down
                log.exception("metrics poll failed")
            time.sleep(max(1.0, self.every_s - (time.time() - started)))
