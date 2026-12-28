"""Each test here MUST terminate. They probe the worst-case scheduler paths:
silent crashes, missing progress, impossible tasks, hung actor starts."""

import multiprocessing as mp
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

import pytest

from atqo import (
    ActorBase,
    ActorSlot,
    MultiProcAPI,
    Scheduler,
    SchedulerStalled,
    SchedulerTask,
    SingleCPUActor,
    SyncAPI,
)
from atqo.distributed_apis import (
    _RESULT_POLL,
    _WORKER_EXIT_DEADLINE,
    _WORKER_STOP_GRACE,
    _pid_alive,
)


class Echo(SingleCPUActor):
    def consume(self, x):
        return x


class AlwaysFails(SingleCPUActor):
    def consume(self, x):
        raise RuntimeError(f"nope: {x}")


class HangsInInit(ActorBase):  # pragma: no cover
    def __init__(self, pid_file: str) -> None:
        Path(pid_file).write_text(str(os.getpid()))
        threading.Event().wait()

    def consume(self, x):
        return x


class OwnsAChild(ActorBase):  # pragma: no cover
    """Starts a child process with its worker and ends it in stop; the child's
    pid goes on a line of pid_file."""

    def __init__(self, pid_file: str) -> None:
        self._child = subprocess.Popen(["sleep", "60"])
        with open(pid_file, "a") as f:
            f.write(f"{self._child.pid}\n")

    def consume(self, secs: float) -> float:
        time.sleep(secs)
        return secs

    def stop(self) -> None:
        self._child.kill()
        self._child.wait()


class TerminatedWhileBuilt(OwnsAChild):  # pragma: no cover
    def __init__(self, pid_file: str) -> None:
        super().__init__(pid_file)
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.2)


class HangsInStop(OwnsAChild):  # pragma: no cover
    def stop(self) -> None:
        threading.Event().wait()


class IgnoresSigterm(ActorBase):  # pragma: no cover
    def __init__(self, pid_file: str) -> None:
        with open(pid_file, "a") as f:
            f.write(f"{os.getpid()}\n")

    def consume(self, x):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        threading.Event().wait()


def _pids(pid_file: Path) -> list[int]:
    return [int(line) for line in pid_file.read_text().split()]


def _all_gone(pids: list[int], within: float) -> bool:
    deadline = time.monotonic() + within
    while True:
        time.sleep(_RESULT_POLL)
        alive = any(_pid_alive(pid) for pid in pids)
        if not alive or time.monotonic() > deadline:
            return not alive


_left_open: list[Scheduler] = []


def _serve_then_end(
    pid_file: str, actor_cls: type[OwnsAChild], killed: bool
) -> None:  # pragma: no cover
    """Runs a task on a worker whose actor owns a child, then waits to be
    killed, or ends this process with the scheduler still open."""
    slot = ActorSlot(actor_cls, kwargs={"pid_file": pid_file}, requirements={"cpu": 1})
    sch = Scheduler(
        actors=[slot], resources={"cpu": 1}, distributed_system=MultiProcAPI
    )
    sch.refill_task_queue([SchedulerTask(0.0)])
    list(sch.iter_until_n_tasks_remain(0))
    _left_open.append(sch)
    if killed:
        Path(pid_file).with_suffix(".served").touch()
        threading.Event().wait()


@pytest.mark.timeout(5)
def test_empty_join_is_instant():
    start = time.monotonic()
    with Scheduler(actors=[Echo], resources={"cpu": 1}) as sch:
        out = sch.join()
    assert out == []
    assert time.monotonic() - start < 1.5


@pytest.mark.timeout(5)
def test_all_failures_terminate():
    with Scheduler(
        actors=[AlwaysFails],
        resources={"cpu": 1},
        distributed_system=SyncAPI,
    ) as sch:
        sch.refill_task_queue(
            [SchedulerTask(i, allowed_fail_count=0) for i in range(5)]
        )
        out = sch.join()
    assert len(out) == 5
    assert all(isinstance(r, RuntimeError) for r in out)


@pytest.mark.timeout(5)
def test_stalled_scheduler_raises():
    class Wedged(SingleCPUActor):
        def consume(self, x):
            threading.Event().wait()  # pragma: no cover

    with Scheduler(
        actors=[Wedged],
        resources={"cpu": 1},
        distributed_system=SyncAPI,
        stall_timeout=0.3,
        poll_interval=0.05,
    ) as sch:
        sch.refill_task_queue([SchedulerTask(1)])
        with pytest.raises(SchedulerStalled):
            sch.join()


@pytest.mark.timeout(10)
def test_cleanup_after_partial_processing():
    class Slow(SingleCPUActor):
        def consume(self, x):
            time.sleep(0.01)
            return x

    with Scheduler(actors=[Slow], resources={"cpu": 2}) as sch:
        sch.refill_task_queue([SchedulerTask(i, actor=Slow) for i in range(50)])
        collected = []
        for r in sch.iter_until_n_tasks_remain(0):
            collected.append(r)
            if len(collected) >= 10:
                break
    assert len(collected) >= 10


@pytest.mark.timeout(5)
def test_repeated_cleanup_idempotent():
    sch = Scheduler(actors=[Echo], resources={"cpu": 1})
    sch.cleanup()
    sch.cleanup()
    sch.cleanup()


@pytest.mark.timeout(5)
def test_join_after_join():
    with Scheduler(actors=[Echo], resources={"cpu": 1}) as sch:
        sch.refill_task_queue([SchedulerTask(1)])
        first = sch.join()
        assert first == [1]
        second = sch.join()
        assert second == []


@pytest.mark.timeout(5)
def test_context_manager_cleans_up_on_exception():
    class Boom(SingleCPUActor):
        def consume(self, x):  # pragma: no cover
            return x

    try:
        with Scheduler(actors=[Boom], resources={"cpu": 1}) as sch:
            sch.refill_task_queue([SchedulerTask(1)])
            raise RuntimeError("user error")
    except RuntimeError:
        pass
    assert sch._closed


@pytest.mark.timeout(10)
def test_hung_worker_start_fails_and_its_worker_is_killed(tmp_path, monkeypatch):
    monkeypatch.setattr("atqo.distributed_apis._WORKER_START_TIMEOUT", 1.0)
    pid_file = tmp_path / "pid"
    slot = ActorSlot(
        HangsInInit, kwargs={"pid_file": str(pid_file)}, requirements={"cpu": 1}
    )
    with Scheduler(
        actors=[slot], resources={"cpu": 1}, distributed_system=MultiProcAPI
    ) as sch:
        with pytest.raises(TimeoutError):
            sch.refill_task_queue([SchedulerTask(1)])
    assert not _pid_alive(int(pid_file.read_text()))


@pytest.mark.timeout(15)
def test_a_timed_out_worker_runs_its_actors_stop(tmp_path):
    """A task timeout interrupts its busy worker to stop the actor, so what the
    actor started does not outlive it."""
    pid_file = tmp_path / "pids"
    slot = ActorSlot(
        OwnsAChild, kwargs={"pid_file": str(pid_file)}, requirements={"cpu": 1}
    )
    with Scheduler(
        actors=[slot],
        resources={"cpu": 1},
        distributed_system=MultiProcAPI,
        task_timeout=0.5,
    ) as sch:
        sch.refill_task_queue([SchedulerTask(60.0, allowed_fail_count=0)])
        out = sch.join()
    assert [type(r) for r in out] == [TimeoutError]
    assert not any(_pid_alive(pid) for pid in _pids(pid_file))


@pytest.mark.timeout(30)
@pytest.mark.parametrize(
    ("actor_cls", "killed"),
    [(OwnsAChild, True), (OwnsAChild, False), (HangsInStop, True)],
    ids=["killed", "left-open", "killed-stop-hangs"],
)
def test_what_actors_started_ends_with_the_schedulers_process(
    tmp_path: Path, actor_cls: type[OwnsAChild], killed: bool
):
    pid_file = tmp_path / "pids"
    args = (str(pid_file), actor_cls, killed)
    proc = mp.get_context("spawn").Process(target=_serve_then_end, args=args)
    proc.start()
    if killed:
        while not pid_file.with_suffix(".served").exists():
            time.sleep(_RESULT_POLL)
        proc.kill()
    proc.join()
    within = _WORKER_EXIT_DEADLINE + _WORKER_STOP_GRACE
    assert _all_gone(_pids(pid_file), within=within)


@pytest.mark.timeout(15)
def test_a_worker_terminated_while_building_its_actor_stops_it(tmp_path: Path):
    pid_file = tmp_path / "pids"
    slot = ActorSlot(
        TerminatedWhileBuilt,
        kwargs={"pid_file": str(pid_file)},
        requirements={"cpu": 1},
    )
    with Scheduler(
        actors=[slot], resources={"cpu": 1}, distributed_system=MultiProcAPI
    ) as sch:
        with pytest.raises(RuntimeError):
            sch.refill_task_queue([SchedulerTask(1)])
    assert not any(_pid_alive(pid) for pid in _pids(pid_file))


@pytest.mark.timeout(15)
def test_a_stop_overrunning_the_grace_takes_what_the_actor_started(
    tmp_path: Path, monkeypatch
):
    monkeypatch.setattr("atqo.distributed_apis._WORKER_STOP_GRACE", 0.5)
    pid_file = tmp_path / "pids"
    slot = ActorSlot(
        HangsInStop, kwargs={"pid_file": str(pid_file)}, requirements={"cpu": 1}
    )
    with Scheduler(
        actors=[slot], resources={"cpu": 1}, distributed_system=MultiProcAPI
    ) as sch:
        sch.refill_task_queue([SchedulerTask(0.0)])
        assert sch.join() == [0.0]
    assert _all_gone(_pids(pid_file), within=_WORKER_STOP_GRACE)


@pytest.mark.timeout(15)
def test_a_worker_ignoring_sigterm_is_killed_after_the_grace(tmp_path, monkeypatch):
    monkeypatch.setattr("atqo.distributed_apis._WORKER_STOP_GRACE", 0.5)
    pid_file = tmp_path / "pids"
    slot = ActorSlot(
        IgnoresSigterm, kwargs={"pid_file": str(pid_file)}, requirements={"cpu": 1}
    )
    with Scheduler(
        actors=[slot],
        resources={"cpu": 1},
        distributed_system=MultiProcAPI,
        task_timeout=0.5,
    ) as sch:
        sch.refill_task_queue([SchedulerTask(1, allowed_fail_count=0)])
        out = sch.join()
    assert [type(r) for r in out] == [TimeoutError]
    assert not _pid_alive(_pids(pid_file)[0])


@pytest.mark.timeout(10)
def test_actor_start_wedging_the_loop_raises_stalled():
    release = threading.Event()

    class BlocksInInit(SingleCPUActor):
        def __init__(self):
            release.wait()

        def consume(self, x):  # pragma: no cover
            return x

    with Scheduler(
        actors=[BlocksInInit], resources={"cpu": 1}, stall_timeout=0.5
    ) as sch:
        try:
            with pytest.raises(SchedulerStalled):
                sch.refill_task_queue([SchedulerTask(1)])
        finally:
            release.set()
