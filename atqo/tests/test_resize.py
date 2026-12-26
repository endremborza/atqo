"""Actor-pool resizes. Starts and stops run off the event loop and overlap, so
a slow one costs time, not the run; a busy surplus actor finishes its task
before it retires, and the new actors start once it has; a worker that breaks
mid-task is replaced instead of reused."""

import gc
import os
import time
from pathlib import Path

import pytest

from atqo import ActorBase, ActorSlot, MultiProcAPI, Scheduler, SchedulerTask
from atqo.distributed_apis import _RESULT_POLL, _WORKER_STOP_GRACE

LIFECYCLE_SECS = 0.8
BUSY_SECS = 1.0


class SlowLifecycle(ActorBase):
    def __init__(self, secs: float = LIFECYCLE_SECS) -> None:
        time.sleep(secs)
        self._secs = secs

    def consume(self, x):
        return x

    def stop(self) -> None:
        time.sleep(self._secs)


class Logged(ActorBase):
    """Appends its init and each task's start and end to a log shared by all
    workers, so a test can see what ran, how often, and in which order."""

    def __init__(self, log: str, tag: str) -> None:
        self._log = log
        self._tag = tag
        self._write("init")

    def consume(self, secs: float) -> float:
        self._write(f"start {secs}")
        time.sleep(secs)
        self._write(f"end {secs}")
        return secs

    def _write(self, event: str) -> None:
        with open(self._log, "a") as f:
            f.write(f"{self._tag} {event}\n")


class Stamp(ActorBase):
    def consume(self, x) -> float:
        time.sleep(0.05)
        return time.monotonic()


class DiesOnce(ActorBase):
    def __init__(self, marker: str) -> None:
        self._marker = Path(marker)

    def consume(self, x):
        if x == "die" and not self._marker.exists():
            self._marker.touch()
            os._exit(1)  # pragma: no cover
        return x


class CollectsWhenSent:
    """A task argument that turns automatic GC off wherever it is unpickled and
    runs a full collection whenever it is pickled, so the collection lands
    inside the send of the manager call carrying it."""

    def __init__(self, x: int) -> None:
        self.x = x

    def __reduce__(self):
        gc.collect()
        return (_without_auto_gc, (self.x,))


def _without_auto_gc(x: int) -> CollectsWhenSent:
    gc.disable()
    return CollectsWhenSent(x)


class PollingEcho(ActorBase):
    def consume(self, arg: CollectsWhenSent) -> int:
        time.sleep(_RESULT_POLL * 1.5)
        return arg.x


def _logged_slots(log: Path, b_lim: int = 1) -> list[ActorSlot]:
    return [
        ActorSlot(
            Logged,
            name=n,
            kwargs={"log": str(log), "tag": n},
            requirements={"lim": lim},
        )
        for n, lim in (("A", 1), ("B", b_lim))
    ]


@pytest.mark.timeout(30)
def test_switch_with_slow_stop_and_slow_start_completes():
    """One actor at a time across two slots: the switch waits for a slow stop
    and then a slow start, however long they take."""
    slots = [ActorSlot(SlowLifecycle, name=n, requirements={"lim": 1}) for n in "AB"]
    with Scheduler(
        actors=slots, resources={"lim": 1}, distributed_system=MultiProcAPI
    ) as sch:
        sch.refill_task_queue(
            [SchedulerTask(1, actor="A"), SchedulerTask(2, actor="B")]
        )
        assert sorted(sch.join()) == [1, 2]


@pytest.mark.timeout(30)
def test_starts_overlap():
    n = 4
    with Scheduler(
        actors=[ActorSlot(SlowLifecycle, requirements={"cpu": 1})],
        resources={"cpu": n},
        distributed_system=MultiProcAPI,
    ) as sch:
        start = time.monotonic()
        sch.refill_task_queue([SchedulerTask(i) for i in range(n)])
        elapsed = time.monotonic() - start
        assert sorted(sch.join()) == list(range(n))
    assert elapsed < 2 * LIFECYCLE_SECS, f"{n} starts took {elapsed:.2f}s"


@pytest.mark.timeout(30)
def test_results_keep_flowing_while_an_actor_starts():
    slots = [
        ActorSlot(Stamp, requirements={"a": 1}),
        ActorSlot(SlowLifecycle, kwargs={"secs": 1.5}, requirements={"b": 1}),
    ]
    with Scheduler(
        actors=slots, resources={"a": 1, "b": 1}, distributed_system=MultiProcAPI
    ) as sch:
        sch.refill_task_queue([SchedulerTask(i, actor="Stamp") for i in range(60)])
        start = time.monotonic()
        sch.refill_task_queue([SchedulerTask(0, actor="SlowLifecycle")])
        end = time.monotonic()
        stamps = [r for r in sch.join() if isinstance(r, float)]
    assert len(stamps) == 60
    assert sum(start < s < end for s in stamps) >= 5


@pytest.mark.timeout(30)
@pytest.mark.parametrize("busy", [1, 2])
def test_drained_busy_actors_finish_their_tasks_before_the_switch(
    tmp_path: Path, busy: int
):
    log = tmp_path / "log"
    a_secs = [BUSY_SECS + i / 10 for i in range(busy)]
    with Scheduler(
        actors=_logged_slots(log, b_lim=busy),
        resources={"lim": busy},
        distributed_system=MultiProcAPI,
    ) as sch:
        sch.refill_task_queue([SchedulerTask(s, actor="A") for s in a_secs])
        time.sleep(BUSY_SECS / 2)
        sch.refill_task_queue([SchedulerTask(0.0, actor="B")])
        out = sch.join()
    events = log.read_text().splitlines()
    assert sorted(out) == sorted([0.0, *a_secs])
    a_runs = sorted(e for e in events if e.startswith("A ") and e != "A init")
    assert a_runs == sorted(f"A {w} {s}" for s in a_secs for w in ("start", "end"))
    assert events.index("B init") > max(events.index(f"A end {s}") for s in a_secs)


@pytest.mark.timeout(30)
@pytest.mark.parametrize("busy", [1, 2])
def test_tasks_timing_out_during_a_drain_fail_and_free_their_slots(
    tmp_path: Path, busy: int
):
    """The timeout is the existing one: reported, the worker killed without a
    stop grace, and, since a drain wants its slot, not replaced."""
    log = tmp_path / "log"
    with Scheduler(
        actors=_logged_slots(log, b_lim=busy),
        resources={"lim": busy},
        distributed_system=MultiProcAPI,
        task_timeout=BUSY_SECS,
    ) as sch:
        sch.refill_task_queue(
            [SchedulerTask(60, actor="A", allowed_fail_count=0) for _ in range(busy)]
        )
        time.sleep(BUSY_SECS / 2)
        start = time.monotonic()
        sch.refill_task_queue([SchedulerTask(0.0, actor="B")])
        elapsed = time.monotonic() - start
        out = sch.join()
    assert elapsed < _WORKER_STOP_GRACE, f"switch took {elapsed:.2f}s"
    errors = [type(r) for r in out if isinstance(r, Exception)]
    assert errors == [TimeoutError] * busy
    assert 0.0 in out
    events = log.read_text().splitlines()
    assert sorted(events[: 2 * busy]) == ["A init"] * busy + ["A start 60"] * busy
    assert events[2 * busy] == "B init"


@pytest.mark.timeout(30)
def test_worker_lost_mid_task_is_replaced(tmp_path: Path):
    slot = ActorSlot(
        DiesOnce, kwargs={"marker": str(tmp_path / "died")}, requirements={"cpu": 1}
    )
    with Scheduler(
        actors=[slot],
        resources={"cpu": 1},
        distributed_system=MultiProcAPI,
        stall_timeout=5,
    ) as sch:
        sch.refill_task_queue([SchedulerTask(x) for x in ["die", 1, 2]])
        out = sch.join()
    assert sorted(out, key=str) == [1, 2, "die"]


@pytest.mark.timeout(30)
def test_result_wait_survives_cyclic_gc():
    """A result wait that outlasts a poll leaves reference cycles holding the
    queues it read; collecting them during a later task's send must not close
    the connection that send is using."""
    n = 3
    with Scheduler(
        actors=[ActorSlot(PollingEcho, requirements={"cpu": 1})],
        resources={"cpu": 1},
        distributed_system=MultiProcAPI,
    ) as sch:
        sch.refill_task_queue(
            [SchedulerTask(CollectsWhenSent(i), allowed_fail_count=0) for i in range(n)]
        )
        out = sch.join()
    assert [r for r in out if isinstance(r, Exception)] == []
    assert sorted(out) == list(range(n))
