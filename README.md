# atqo

[![pypi](https://img.shields.io/pypi/v/atqo.svg)](https://pypi.org/project/atqo/)

Async task queue orchestrator with resource-aware scheduling.

Each actor class declares what it consumes (`requirements`); the scheduler holds the pool (`resources`) and decides how many actors of each class to run. Its locks hold across every thread and process of the machine.

## Install

```bash
uv add atqo
```

## Usage

```python
from atqo import ActorBase, Scheduler, SchedulerTask, SingleCPUActor

class Scraper(SingleCPUActor):
    def consume(self, url):
        return fetch(url)

class HeavyActor(ActorBase):
    requirements = {"cpu": 2, "mem": 4}
    def consume(self, arg):
        return process(arg)

scheduler = Scheduler(
    actors=[Scraper, HeavyActor],
    resources={"cpu": 8, "mem": 16},
)

scheduler.refill_task_queue(
    [SchedulerTask(u, actor=Scraper) for u in urls]
    + [SchedulerTask(j, actor=HeavyActor) for j in jobs]
)
results = scheduler.join()
```

## Locks

A lock is an `flock` on a lock file, so while it is held no other holder gets it: not another thread, not a worker of this or another scheduler, not any other process of the machine. The kernel drops it when its holder exits, however it exits.

```python
from atqo import FileLock, get_lock

with get_lock("site_a"):  # any string names a lock
    ...

lock = FileLock(data_dir / ".lock")  # a lock beside the data it guards
if lock.acquire(blocking=False):
    try:
        ...
    finally:
        lock.release()
```

A named lock's file is in `atqo.locks.LOCK_DIR`, under `XDG_RUNTIME_DIR` when that is set, and processes share a named lock only when they agree on it: a lock that has to hold for whatever touches a path is a `FileLock` beside the path. A `FileLock` pickles unheld, so an actor under `MultiProcAPI` can take one as an argument. Lock files are never deleted, since deleting one under a waiter would let two holders in.

## Simple parallel API

```python
from atqo import parallel_map, parallel_consume

results = parallel_map(expensive_fn, items, workers=4)
parallel_consume(MyActor, items, workers=4)
```

## Patterns

### Stateful actors (logged-in browser, warm cache, etc.)

Register a separate actor class. Its `__init__` performs the setup; the scheduler routes tasks needing that state via `actor=`.

```python
class Browser(ActorBase):
    requirements = {"browser_slot": 1}
    def __init__(self): 
        self.driver = open_browser()
    def consume(self, url): 
        return self.driver.fetch(url)

class LoggedInBrowser(Browser):
    def __init__(self):
        super().__init__()
        self.driver.login(USER, PW)

scheduler = Scheduler(
    actors=[Browser, LoggedInBrowser],
    resources={"browser_slot": 4},
)
SchedulerTask(url, actor=LoggedInBrowser)
```

## Hang protection

Blocking waits in the scheduler re-check their exit conditions on a poll interval rather than blocking indefinitely. Optional knobs on `Scheduler(...)`:

- `task_timeout`: per-task wall-clock cap. Exceeded attempts fail like any exception (count against `allowed_fail_count`). Under `MultiProcAPI` the busy worker gets SIGTERM, which interrupts the task to run the actor's `stop()` and exit, so what the actor started does not outlive it; a worker still alive after `_WORKER_STOP_GRACE` (a task stuck in C code that never returns to the interpreter, or one that ignores SIGTERM) is killed without its `stop()`. `cleanup()` stops a worker still holding a task the same way.
- `stall_timeout`: if nothing progresses (a task taken or finished, the number of running actors changing) for this long, raise `SchedulerStalled`, whether waiting on results or on a resize. A start or a stop still under way is not progress, so it has to exceed the slowest actor start. This also bounds the task-enqueue wait — without it, enqueuing onto a wedged event loop can block indefinitely (`_put_timeout` defaults to `None`).

A resize never cuts a task short. It first retires the surplus actors, an idle one at once and a busy one once its current task is done (a hung task is still bounded by `task_timeout` and `stall_timeout`), and only then starts the new ones, so the resource pool is never oversubscribed; an actor that is being replaced keeps its place meanwhile. A resize has no fixed ceiling of its own. Under `MultiProcAPI` starts and stops run off the event loop and overlap, so each phase lasts as long as its slowest actor rather than their sum and the other actors keep working meanwhile; a worker that has not finished constructing its actor within `_WORKER_START_TIMEOUT` is killed and the resize raises `TimeoutError`. Under the default `SyncAPI` they run inline, one after another, and only `stall_timeout` bounds them. A worker that dies mid-task, or whose channel breaks, is replaced, and the attempt counts against `allowed_fail_count`; a task out of attempts has an `ActorBroken` as its result.

`cleanup()` always terminates: it cancels listeners and stops the event loop unconditionally. `join()` first waits for the remaining results, which `stall_timeout` bounds.

Under `MultiProcAPI` a worker stops its actor however its life ends: on retirement, a task timeout, `cleanup()`, the scheduler's process exiting without `cleanup()`, or, on Linux, that process dying (SIGKILL, a crash). Each stop gets `_WORKER_STOP_GRACE`, after which the scheduler kills the worker's process group, which holds whatever its actor started (a browser) unless that left the group. A worker whose scheduler is gone kills its process group itself at `_WORKER_EXIT_DEADLINE`. Workers lead their own process groups, so a terminal's Ctrl-C reaches only the scheduler's process, whose cleanup or exit stops them.
