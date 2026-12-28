# atqo

Async task-queue orchestrator with resource-aware scheduling. Actor classes declare what they consume; the scheduler holds a fixed resource pool and decides how many of each actor to run; its locks hold across every thread and process of the machine. Drives aswan's parallel collection workers; datazimmer reaches it only transitively through aswan.

## Where to look

- `atqo/core.py` — the heart (the big module). `Scheduler` is the orchestrator: it runs an asyncio event loop in a **daemon thread** (`_start_loop` / `_get_loop_of_daemon`) and coordinates the rest.
  - `ActorSlot` / `_Slot` / `_to_slot` — a *slot* is an actor class bound to a resource profile and init kwargs, so one actor class can back several profiles (this is what aswan registers one-of per handler).
  - `TaskQueue`, `ActorSet` — the pending-task buffer and the live actor pool.
  - `SchedulerTask` (a unit of work: arg + `actor=` + `allowed_fail_count`) and `TaskResult`.
- `atqo/bases.py` — `ActorBase` (ABC, override `consume`; declare `requirements`), `SingleCPUActor` (`requirements={"cpu": 1}`), `DistAPIBase` (distribution-backend ABC: `start_actor`/`stop_actor` are coroutines, inline by default, so a backend whose lifecycle blocks moves it off the loop).
- `atqo/distributed_apis.py` — the two backends: `SyncAPI` (in-process) and `MultiProcAPI` (subprocess workers via `MPActorWrap`), plus the worker-liveness machinery (`_recv_or_worker_died`, `_pid_alive`, `_set_parent_death_signal`, queue poisoning, `_stop_and_exit`, the SIGTERM handler that has a worker stop its actor and `os._exit`, and `_arm_exit_deadline`, which bounds every stop a worker runs: at `_WORKER_EXIT_DEADLINE` a SIGALRM handler kills the worker's process group, and `faulthandler`'s watchdog, a C thread, ends a worker stuck where that handler cannot run). A worker stops its actor however its loop ends: a pill, SIGTERM, its manager going away, an exception. Each worker leads its own process group, and `MPActorWrap._kill` kills the group, so what its actor started (a browser) goes with it. `MultiProcAPI` starts its manager and starts and stops workers on its own thread pool; each `MPActorWrap` awaits results on one thread with its own manager proxies (a process pool there re-unpickles the proxies per task, and the cyclic GC then closes the connection they share mid-call).
- `atqo/exchange.py` — resource accounting: `ResourceExchange` + `NumStore` + `BarterFinder` + `ExchangeState` decide, given the pool and live actors, how many of each slot may start. This is the scheduling brain.
- `atqo/locks.py` — `FileLock` (an `flock` on a descriptor each acquire opens, so threads sharing one lock exclude each other too; it pickles unheld) and `get_lock`/`acquire_lock` (a name hashed to a file in `LOCK_DIR`). Nothing in the scheduler uses them.
- `atqo/simplified_functions.py` — the no-scheduler-boilerplate API: `parallel_map`, `parallel_consume`, `get_simp_scheduler`, `BatchProd`.
- `atqo/exceptions.py` — the hierarchy (`SchedulerStalled`, `NotEnoughResources(ToContinue)`, `UnknownActor/Resource`, `ActorListenBreaker`/`ActorBroken`) and the worker-exception transport (`DistantException`, `RemoteTraceback`).
- `atqo/tests/` — one module per area; `test_hang_resistance` guards the hang invariant, `test_resize` the actor lifecycle across resizes (overlapping starts, drains of busy actors, a resize meeting a replacement, abandoned resizes, broken workers), `test_coverage_gaps` targets branches the behaviour suites don't reach, `integration/test_io.py` runs `parallel_map` against real files under both backends.

## Architecture in one sentence

A `Scheduler` runs an asyncio loop on a daemon thread; a `ResourceExchange` decides how many actors of each slot (actor class + `requirements`) can run against the static `resources` pool; `SchedulerTask`s flow through a `TaskQueue` to actors backed by a `DistAPI` (in-process `SyncAPI` or subprocess `MultiProcAPI`) — and every blocking wait polls, so `cleanup()` always terminates and `stall_timeout` bounds the rest.

## Conventions

- Python per `requires-python`, type hints, `ruff` (line length 88), `uv` for env.
- No runtime dependencies: the core is stdlib (asyncio + multiprocessing). `tqdm` is imported lazily for `pbar` and ships only in the `fancy` extra.
- Hang resistance is a hard invariant — new blocking waits must be bounded and covered by `test_hang_resistance`.
- Coverage follows into worker processes (`concurrency` under `[tool.coverage.run]`), so worker code counts like any other. `# pragma: no cover` marks code that cannot record (other-platform branches, and workers that die by `os._exit` or a kill, which never write their data) and defensive branches no test reaches. A worker that exits normally must be joined before the parent moves on, or its data lands after pytest-cov has combined.

## Known sharp edges

- **`MultiProcAPI` crosses a pickle boundary**: actors, task args, return values and raised exceptions must all pickle; closures/lambdas won't cross. A worker exception comes back as itself with the worker traceback as text in its `__cause__` (a `RemoteTraceback`), since traceback objects don't pickle.
- **Orphan protection is Linux-specific** — `_set_parent_death_signal` has the kernel SIGTERM the manager and each worker when the thread that started it exits, not the process: that is why both start on a lifecycle thread, which exits at `MultiProcAPI.join` or with the scheduler's process. A worker then stops its actor, so a killed scheduler leaves nothing its actors started (a browser) behind. On other platforms only `cleanup()` and the manager's own shutdown at interpreter exit stop workers. A worker left to stop on its own (its scheduler killed, or exiting without `cleanup()`) kills its process group itself at `_WORKER_EXIT_DEADLINE`, later than the scheduler's kill so that one comes first while there is a scheduler. Only a worker stuck where its SIGALRM handler cannot run (a C call that never returns to the interpreter, SIGALRM blocked) is ended alone, by the `faulthandler` watchdog. A `SyncAPI` actor lives in the scheduler's process, and a kill takes its `stop()` with it. Workers lead their own process groups, so a terminal's Ctrl-C and Ctrl-Z reach only the scheduler's process, whose cleanup or exit stops them.
- **Hang knobs** on `Scheduler(...)`: `task_timeout` (per-task wall clock, counts as a failure; `MPActorWrap.stop` sends a busy worker SIGTERM so its actor's `stop()` runs, and SIGKILLs its process group after `_WORKER_STOP_GRACE`, an idle one gets the pill), `stall_timeout` (no-progress → `SchedulerStalled`). A resize has no ceiling of its own: `_set_actor_sets` drains first (a busy surplus actor retires after its current task; an actor that breaks or times out while a pill is waiting takes the pill instead of being replaced; an actor being replaced keeps its place in the running count), then starts, and waits on the stall watch, which a start or stop under way does not feed; an abandoned resize withdraws its pills and stops the actors it had begun to start; a `MultiProcAPI` start is bounded by `_WORKER_START_TIMEOUT`.
- **A named lock holds only among processes that agree on `LOCK_DIR`**, which follows `XDG_RUNTIME_DIR` (a cron job or a container may lack it); a lock for a path that any process may touch is a `FileLock` beside it. A blocking `acquire` has no timeout: under `MultiProcAPI` `task_timeout` still cuts a worker waiting on one, since its SIGTERM handler exits, while on a thread nothing does.

## Running

```bash
branb test                                      # ~30 s; ruff format + fix, full suite, coverage
uv run pytest atqo/tests/<module>.py -k <name>  # narrow repro only
```

`branb test` formats and lint-fixes the package before testing, so expect it to touch source files, and it rewrites the committed `coverage/report.md` (HTML under `coverage/html`). Commit its output as is.
