## v3.0.1

- A `MultiProcAPI` worker now stops its actor however its life ends: on a pill, SIGTERM, its manager going away, or an exception. A SIGTERM that arrives while the actor is still being built waits until construction finishes, so what the actor started is stopped too.
- A scheduler that is killed or exits without `cleanup()` no longer leaves what its actors started (a browser, say) running on Linux. The parent-death signal is now SIGTERM, so workers get to run `stop()`, and the manager is covered too.
- Each worker leads its own process group, and a stop that overruns `_WORKER_STOP_GRACE`, or a start that times out, kills the whole group. A worker whose scheduler is gone kills its group itself at `_WORKER_EXIT_DEADLINE`, with a `faulthandler` watchdog behind it. A terminal's Ctrl-C and Ctrl-Z now reach only the scheduler's process, whose cleanup stops the workers.

---

## v3.0.0

- **Breaking:** Rate limiting is removed: `RateLimit`, `Scheduler(rate_limits=...)`, `SchedulerTask.rate_costs`, `UnknownRateLimit` and `ImpossibleRateCost` are gone. `SchedulerTask`'s third positional field is now `allowed_fail_count`.
- **Breaking:** `Scheduler(poison_timeout=...)`, `DEFAULT_POISON_TIMEOUT` and `ACTOR_RESIZE_TIMEOUT_MULTIPLIER` are removed. A resize drains first and force-cancels nothing, and it has no ceiling of its own beyond `stall_timeout`.
- **Breaking:** `DistAPIBase.get_running_actor` and `kill` are replaced by the coroutines `start_actor` and `stop_actor`. Custom distribution backends must be updated.
- **Breaking:** `ActorPoisoned` is replaced by the new public `ActorBroken`.
- **Breaking:** `get_lock` and `acquire_lock` now return a `FileLock`, an `flock` on a lock file under `LOCK_DIR`. It excludes every thread and process on the machine, and the old in-process and manager lock stores (`atqo.lock_stores`) are removed.
- Added `FileLock(path)`, a lock placed beside the data it guards. It supports `acquire(blocking=False)`, is released by the kernel when its holder exits, and pickles unheld.
- A resize retires surplus actors first, an idle one at once and a busy one after its current task, and only then starts new ones, so the resource pool is never oversubscribed.
- Starts and stops overlap under `MultiProcAPI` only: it runs them off the event loop, so other actors keep working during a resize. Under `SyncAPI` they run inline, one after another.
- A worker that has not constructed its actor within `_WORKER_START_TIMEOUT` is killed and the resize raises `TimeoutError`.
- A worker that dies mid-task, or whose channel breaks, is `ActorBroken` and is replaced. The attempt counts against `allowed_fail_count`, and a task out of attempts has the `ActorBroken` as its result.
- On a task timeout or `cleanup()`, a busy worker gets SIGTERM so its actor's `stop()` runs, and anything the actor started, such as a browser, no longer outlives it. SIGKILL follows after `_WORKER_STOP_GRACE`.
- `stall_timeout` bounds a resize as well as the wait for results, and a change in the running-actor count counts as progress.
- Fixed a worker keeping its task flag set after a result wait failed.
- Fixed a cyclic-GC race that could close the manager connection mid-call under `MultiProcAPI`.

---

## v2.1.0

- Added `ActorSlot` to register several resource profiles (and init kwargs) for one actor class under a single `Scheduler`, addressable by name from `SchedulerTask(actor=...)`.
- Multiproc workers that die mid-task (segfault, OOM, kill) without answering now surface as a failure instead of hanging `join()`/`stop()` indefinitely; the parent also kills workers if it dies (Linux).
- Dropped the `tblib` runtime dependency: `atqo` now has zero runtime dependencies. Worker tracebacks are shipped as text and attached as `__cause__` via a `RemoteTraceback` instead of a `tblib.Traceback` object on `DistantException`.

---

## v2.0.0

cleaner rated, focused
