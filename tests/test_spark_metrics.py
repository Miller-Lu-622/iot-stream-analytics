from iot_pipeline.checks import CheckRules, ClusterChecks
from iot_pipeline.spark_metrics import executor_lines, worker_line


def executor(eid, gc, duration, failed=0, active=True, host="172.18.0.9"):
    return {"id": eid, "hostPort": f"{host}:40001", "isActive": active, "memoryUsed": 1000, "maxMemory": 4000,
            "activeTasks": 1, "completedTasks": 50, "failedTasks": failed, "totalGCTime": gc,
            "totalDuration": duration, "totalShuffleRead": 10, "totalShuffleWrite": 20}


def test_executor_lines_skip_driver_and_compute_gc_share_between_polls():
    prev = {}
    first, failed = executor_lines([{"id": "driver"}, executor("0", 100, 10_000)], prev, 1)
    assert len(first) == 1 and "gc_time_share" not in first[0] and failed == 0
    assert first[0].startswith("spark_executors,executor=0,host=172.18.0.9 ")
    second, failed = executor_lines([executor("0", 600, 20_000, failed=3)], prev, 2)
    assert "gc_time_share=0.05 " in second[0]  # 500 ms GC in 10 s of task time
    assert failed == 3


def test_worker_line_counts_alive_workers():
    master = {"cores": 6, "coresused": 6, "memory": 4096, "memoryused": 2304,
              "workers": [{"state": "ALIVE"}, {"state": "DEAD"}], "activeapps": [{}, {}]}
    line, alive = worker_line(master, 5)
    assert alive == 1
    assert "workers_alive=1i" in line and "workers_known=2i" in line and "apps_running=2i" in line


def test_worker_down_and_back():
    c = ClusterChecks(CheckRules())
    assert c.workers(2, 0) == []
    down = c.workers(1, 30_000)
    assert [(a.check, a.state, a.value, a.threshold) for a in down] == [("worker_down", "firing", 1.0, 2.0)]
    assert c.workers(2, 60_000) == []  # needs two good polls
    assert [a.state for a in c.workers(2, 90_000)] == ["resolved"]


def test_task_failures():
    c = ClusterChecks(CheckRules())
    assert [a.state for a in c.task_failures(4, 0)] == ["firing"]
    assert c.task_failures(0, 1) == []
    assert [a.state for a in c.task_failures(0, 2)] == ["resolved"]
