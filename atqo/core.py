import asyncio
import concurrent.futures as cf
import logging
import time
import uuid
from dataclasses import dataclass, field
from functools import partial
from queue import Empty, Queue
from threading import Thread
from typing import Any, Callable, Iterable, Optional, Union

from .bases import ActorBase, DistAPIBase
from .distributed_apis import SyncAPI
from .exceptions import (
    ActorBroken,
    ActorListenBreaker,
    DistantException,
    NotEnoughResources,
    NotEnoughResourcesToContinue,
    SchedulerStalled,
    UnknownActor,
    UnknownResource,
)
from .exchange import ResourceExchange
from .rate import RateGate, RateLimit
from .utils import dic_val_filt

POISON_PILL = None
DEFAULT_POLL_INTERVAL = 0.05


def _start_loop(loop: asyncio.AbstractEventLoop) -> None:
    asyncio.set_event_loop(loop)
    loop.run_forever()


def _get_loop_of_daemon():
    loop = asyncio.new_event_loop()
    thread = Thread(target=_start_loop, args=(loop,), daemon=True)
    thread.start()
    return loop, thread


def _default_resources() -> dict[str, int]:
    from multiprocessing import cpu_count

    return {"cpu": cpu_count()}


def _underlying_class(actor) -> type[ActorBase]:
    cls = actor.func if isinstance(actor, partial) else actor
    if not isinstance(cls, type) or not issubclass(cls, ActorBase):
        raise TypeError(f"{actor!r} is not an ActorBase subclass or partial of one")
    return cls


@dataclass
class ActorSlot:
    """A named scheduler slot backed by an ``ActorBase`` subclass.

    Multiple slots may share one actor class, each carrying its own ``kwargs``
    (passed to the constructor) and ``requirements`` (resource profile). This
    lets one actor class back several distinct resource profiles without
    subclassing it per profile. Reference a slot from a task with
    ``SchedulerTask(arg, actor=slot_name)``.

    ``name`` defaults to the class name; ``requirements`` defaults to the
    class-level ``requirements``.
    """

    actor: type[ActorBase]
    name: Optional[str] = None
    kwargs: dict = field(default_factory=dict)
    requirements: Optional[dict[str, int]] = None

    @property
    def key(self) -> str:
        return self.name if self.name is not None else self.actor.__name__

    def _partial(self) -> partial:
        return partial(self.actor, **self.kwargs)

    def _requirements(self) -> dict[str, int]:
        explicit = self.requirements
        return dict(self.actor.requirements if explicit is None else explicit)


@dataclass
class _Slot:
    name: str
    creator: partial
    requirements: dict[str, int]


def _to_slot(entry: Union[type[ActorBase], partial, ActorSlot]) -> _Slot:
    if isinstance(entry, ActorSlot):
        return _Slot(entry.key, entry._partial(), entry._requirements())
    cls = _underlying_class(entry)
    creator = entry if isinstance(entry, partial) else partial(entry)
    return _Slot(cls.__name__, creator, dict(cls.requirements))


class _StallWatch:
    """Raises ``SchedulerStalled`` once ``progress()`` has stayed the same for
    ``timeout`` seconds; never, if ``timeout`` is None."""

    def __init__(self, timeout: Optional[float], progress: Callable[[], dict]):
        self._timeout = timeout
        self._progress = progress
        self.reset()

    def reset(self) -> None:
        self._seen = self._progress()
        self._since = time.monotonic()

    def check(self) -> None:
        current = self._progress()
        if current != self._seen:
            self._seen, self._since = current, time.monotonic()
        elif self._timeout is not None:
            if time.monotonic() - self._since > self._timeout:
                raise SchedulerStalled(f"no progress for {self._timeout}s; {current}")


class Scheduler:
    """Resource-aware async task scheduler.

    Hang protection:
      - All blocking waits use ``poll_interval`` and re-check exit conditions.
      - If ``stall_timeout`` is set, no progress for that long raises
        ``SchedulerStalled``, whether waiting on results or on a resize.
      - If ``task_timeout`` is set, individual tasks taking longer fail their
        attempt (and may exhaust ``allowed_fail_count``).
      - A resize first retires surplus actors, an idle one at once and a busy
        one once its current task is done (which only ``task_timeout`` cuts
        short), then starts the new ones. The dist API decides whether starts
        and stops overlap and what bounds each; there is no ceiling on the
        whole. An actor being replaced counts as running throughout.
      - ``cleanup()`` always cancels listeners and stops the loop; ``join()``
        first waits for the remaining results, which ``stall_timeout`` bounds.
    """

    def __init__(
        self,
        actors: Optional[Iterable[Union[type[ActorBase], partial, ActorSlot]]] = None,
        resources: Optional[dict[str, int]] = None,
        rate_limits: Optional[dict[str, RateLimit]] = None,
        distributed_system: type[DistAPIBase] = SyncAPI,
        task_timeout: Optional[float] = None,
        stall_timeout: Optional[float] = None,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
        verbose: bool = False,
    ) -> None:
        actors = list(actors or [])
        resources = dict(resources) if resources is not None else _default_resources()
        rate_limits = dict(rate_limits) if rate_limits else {}

        slots: dict[str, _Slot] = {}
        for entry in actors:
            slot = _to_slot(entry)
            if slot.name in slots:
                raise ValueError(f"actor slot {slot.name!r} registered more than once")
            slots[slot.name] = slot

        for slot in slots.values():
            for res, n in slot.requirements.items():
                if res not in resources:
                    raise UnknownResource(
                        f"{slot.name} requires {res!r}, not in scheduler "
                        f"resources {list(resources)}"
                    )
                if not isinstance(n, int) or n <= 0:
                    raise ValueError(
                        f"{slot.name}.requirements[{res!r}] must be a positive "
                        f"int, got {n!r}"
                    )
                if n > resources[res]:
                    raise NotEnoughResources(
                        f"{slot.name} requires {res}={n} but resource pool "
                        f"has {res}={resources[res]}"
                    )

        self._slots = slots
        self._resources = resources
        self._rate_gate = RateGate(rate_limits)
        self._task_timeout = task_timeout
        self._stall_timeout = stall_timeout
        self._poll_interval = poll_interval
        self._put_timeout = stall_timeout
        self._verbose = verbose

        self._loop, self._thread = _get_loop_of_daemon()
        self._result_queue: Queue[TaskResult] = Queue()
        self._task_queues: dict[str, TaskQueue] = {
            name: TaskQueue(self._loop) for name in self._slots
        }
        self._dist_api = distributed_system()
        self._actor_sets: dict[str, ActorSet] = {
            name: ActorSet(
                slot.creator,
                self._dist_api,
                slot.name,
                self._task_queues[name],
                self._result_queue,
                self._loop,
                self._rate_gate,
                self._task_timeout,
                self._verbose,
            )
            for name, slot in slots.items()
        }
        self._exchange = ResourceExchange(
            {name: slot.requirements for name, slot in slots.items()}, resources
        )
        self._closed = False
        self._log(
            "scheduler ready",
            actors=[s.name for s in slots.values()],
            resources=resources,
        )

    def __del__(self):
        try:
            self.cleanup()
        except Exception:
            pass

    def __enter__(self) -> "Scheduler":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.cleanup()
        return False

    def process(
        self,
        batch_producer: Callable[[], list["SchedulerTask"]],
        min_queue_size: int = 0,
    ):
        while True:
            next_batch = batch_producer()
            batch_size = len(next_batch)
            empty_batch = batch_size == 0
            self._log(
                "empty batch" if empty_batch else "new batch",
                size=batch_size,
                was_done=self.is_empty,
            )
            if self.is_empty and empty_batch:
                self._reorganize_actors()
                break
            self.refill_task_queue(next_batch)
            target = 0 if empty_batch else min_queue_size
            try:
                yield from self.iter_until_n_tasks_remain(target)
            except KeyboardInterrupt:  # pragma: no cover
                self._log("Interrupted")
                break

    def refill_task_queue(self, task_batch: Iterable["SchedulerTask"]):
        tasks = list(task_batch)
        for task in tasks:
            self._validate_task(task)
        if not tasks:
            return
        delta: dict = {}
        for task in tasks:
            delta[task.actor] = delta.get(task.actor, 0) + 1
        need = {
            cls: tq.size + delta.get(cls, 0) for cls, tq in self._task_queues.items()
        }
        new_ideals = self._exchange.set_values(need)
        if (
            any(v > 0 for v in need.values()) and self._exchange.idle
        ):  # pragma: no cover
            self.cleanup()
            raise NotEnoughResourcesToContinue(
                f"no actor type can fulfill demand "
                f"{ {c: n for c, n in need.items() if n} }"
            )
        self._set_actor_sets(new_ideals)
        for task in tasks:
            self._task_queues[task.actor].put(task, timeout=self._put_timeout)

    def iter_until_n_tasks_remain(self, remaining_tasks: int = 0):
        if self._closed:
            return
        stall = self._stall_watch()
        while True:
            if (
                self._in_progress_or_queued <= remaining_tasks
                and self._result_queue.empty()
            ):
                return
            try:
                tr = self._result_queue.get(timeout=self._poll_interval)
            except Empty:
                stall.check()
                continue
            stall.reset()
            if (tr.source_queue.size == 0) and (self.queued_task_count > 0):
                self._reorganize_actors()
            yield tr.value

    def join(self):
        if self._closed:
            return []
        try:
            out = list(self.iter_until_n_tasks_remain(0))
        except Exception:
            self.cleanup()
            raise
        self.cleanup()
        return out

    def cleanup(self):
        if self._closed:
            return
        self._closed = True

        async def _shutdown():
            tasks: list[asyncio.Task] = []
            for aset in self._actor_sets.values():
                tasks.extend(aset._actor_listening_async_task_dict.values())
                tasks.append(aset.poison_queue.getting_task)
            for q in self._task_queues.values():
                tasks.append(q.getting_task)
            for t in tasks:
                if not t.done():
                    t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            for aset in self._actor_sets.values():
                aset._actor_listening_async_task_dict.clear()

        if self._loop.is_running():
            try:
                fut = asyncio.run_coroutine_threadsafe(_shutdown(), self._loop)
                fut.result(timeout=2.0)
            except (cf.TimeoutError, RuntimeError):
                pass

        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
        except RuntimeError:  # pragma: no cover
            pass
        try:
            self._dist_api.join()
        except Exception:  # pragma: no cover
            pass

    @property
    def is_empty(self) -> bool:
        return self.is_idle and self._result_queue.empty()

    @property
    def is_idle(self) -> bool:
        return not self._in_progress_or_queued

    @property
    def queued_task_count(self) -> int:
        return sum(tq.size for tq in self._task_queues.values())

    def _validate_task(self, task: "SchedulerTask"):
        if task.actor is None:
            if len(self._slots) != 1:
                raise UnknownActor(
                    "task.actor=None requires exactly one registered actor "
                    f"slot; have {list(self._slots)}"
                )
            task.actor = next(iter(self._slots))
        else:
            task.actor = self._resolve_actor_key(task.actor)
        if task.rate_costs:
            self._rate_gate.validate_cost(task.rate_costs)

    def _resolve_actor_key(self, actor):
        if isinstance(actor, ActorSlot):
            key = actor.key
        elif isinstance(actor, str):
            key = actor
        else:
            key = _underlying_class(actor).__name__
        if key not in self._slots:
            raise UnknownActor(
                f"task.actor={actor!r} not registered; have {list(self._slots)}"
            )
        return key

    def _stall_watch(self) -> _StallWatch:
        return _StallWatch(self._stall_timeout, self._progress)

    def _progress(self) -> dict[str, int]:
        return {
            "in_progress_or_queued": self._in_progress_or_queued,
            "queued": self.queued_task_count,
            "actors": self._running_consumer_count,
        }

    def _log(self, msg, **kwargs):
        if self._verbose:
            ctx = {
                "api": type(self._dist_api).__name__,
                "queued": self.queued_task_count,
                "working": self._running_consumer_count,
                **kwargs,
            }
            logging.getLogger("atqo.scheduler").info(f"{msg} {ctx}")

    def _reorganize_actors(self):
        need_dic = {cls: tq.size for cls, tq in self._task_queues.items()}
        curr = {cls: aset.running_actor_count for cls, aset in self._actor_sets.items()}
        new_ideals = self._exchange.set_values(need_dic)
        for tag, dic in [("need", need_dic), ("from", curr), ("to", new_ideals)]:
            self._log(f"reorganizing {tag} {dic_val_filt(dic)}")
        self._set_actor_sets(new_ideals)
        if self.queued_task_count and self._exchange.idle:  # pragma: no cover
            self.cleanup()
            raise NotEnoughResourcesToContinue(
                f"{self.queued_task_count} tasks remaining and no launchable actors"
            )

    def _set_actor_sets(self, ideals: dict):
        targets = [(self._actor_sets[cls], n) for cls, n in ideals.items()]
        if all(aset.running_actor_count == n for aset, n in targets):
            return

        async def _run_all():
            # surplus actors give their resources back before new ones take them
            drains = (a.drain_to(n) for a, n in targets if n < a.running_actor_count)
            drained = await asyncio.gather(*drains, return_exceptions=True)
            starts = (
                a.add_new_actor()
                for a, n in targets
                for _ in range(a.running_actor_count, n)
            )
            return drained + await asyncio.gather(*starts, return_exceptions=True)

        fut = asyncio.run_coroutine_threadsafe(_run_all(), loop=self._loop)
        stall = self._stall_watch()
        try:
            while not cf.wait([fut], timeout=self._poll_interval).done:
                stall.check()
        except BaseException:
            fut.cancel()
            raise
        for r in fut.result():
            if isinstance(r, BaseException):
                raise r

    @property
    def _running_consumer_count(self):
        return sum(aset.running_actor_count for aset in self._actor_sets.values())

    @property
    def _in_progress_or_queued(self):
        return self.queued_task_count + sum(
            aset.in_prog for aset in self._actor_sets.values()
        )


class TaskQueue:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.queue: asyncio.Queue = asyncio.Queue()
        self.getting_task = loop.create_task(self.queue.get())

    def pop(self):
        out = self.getting_task.result()
        self.getting_task = self.loop.create_task(self.queue.get())
        return out

    def put(self, item, timeout: Optional[float] = None):
        fut = asyncio.run_coroutine_threadsafe(self.queue.put(item), self.loop)
        try:
            fut.result(timeout=timeout)
        except cf.TimeoutError as e:
            fut.cancel()
            raise SchedulerStalled(
                "event loop unresponsive: failed to enqueue task within "
                f"{timeout}s (an actor is likely blocking the loop)"
            ) from e

    def done(self):
        return self.getting_task.done()

    @property
    def size(self):
        return self.queue.qsize() + int(self.getting_task.done())


class ActorSet:
    def __init__(
        self,
        actor_partial: partial,
        dist_api: DistAPIBase,
        name: str,
        task_queue: TaskQueue,
        result_queue: Queue,
        loop: asyncio.AbstractEventLoop,
        rate_gate: RateGate,
        task_timeout: Optional[float],
        debug: bool,
    ) -> None:
        self.actor_partial = actor_partial
        self.dist_api = dist_api
        self.name = name
        self._task_queue = task_queue
        self._result_queue = result_queue
        self._loop = loop
        self._rate_gate = rate_gate
        self._task_timeout = task_timeout
        self._debug = debug

        self.poison_queue = TaskQueue(loop)
        self._retired = asyncio.Event()
        # a listener stays here until its last actor has stopped, so an actor
        # that is being replaced still counts as running
        self._actor_listening_async_task_dict: dict[str, asyncio.Task] = {}
        self.in_prog = 0

    def __repr__(self):
        return (
            f"ActorSet({self.name}, "
            f"running={self.running_actor_count}, in_prog={self.in_prog})"
        )

    async def drain_to(self, target_count: int):
        """Poison the surplus actors: an idle one retires at once, a busy one
        once its current task is done. Returns when every retired actor has
        stopped."""
        for _ in range(self.running_actor_count - target_count):
            self.poison_queue.queue.put_nowait(POISON_PILL)
        try:
            while self.running_actor_count > target_count:
                self._retired.clear()
                await self._retired.wait()
        finally:
            # a pill nobody took (the drain was abandoned, or an actor left
            # without one) would retire an actor a later resize wants
            while self._withdraw_pill():
                pass

    def _withdraw_pill(self) -> bool:
        if not self.poison_queue.queue.empty():
            self.poison_queue.queue.get_nowait()
            return True
        if self.poison_queue.done():
            self.poison_queue.pop()
            return True
        return False

    async def add_new_actor(self):
        running_actor = await self._start()
        listener_name = uuid.uuid1().hex
        coro = self._listen(running_actor=running_actor, name=listener_name)
        task = self._loop.create_task(coro, name=listener_name)
        self._actor_listening_async_task_dict[listener_name] = task

    @property
    def running_actor_count(self):
        return len(self._actor_listening_async_task_dict)

    async def _listen(self, running_actor: ActorBase, name: str):
        """Serves tasks with one actor at a time, replacing a broken one, until
        a pill retires it."""
        try:
            while True:
                try:
                    replace = await self._serve(running_actor)
                finally:
                    await self._stop(running_actor)
                # a pill waiting for a surplus actor retires this one instead
                if not replace or self._withdraw_pill():
                    return
                running_actor = await self._start()
        except Exception as e:  # pragma: no cover
            self._log("listener crashed", error=repr(e))
            self._result_queue.put(TaskResult(e, False, self._task_queue))
        finally:
            self._actor_listening_async_task_dict.pop(name, None)
            self._retired.set()

    async def _serve(self, running_actor: ActorBase) -> bool:
        """Runs tasks until a pill, or until the actor must be replaced."""
        while True:
            next_task, src_q = await self._get_next_task()
            if next_task is POISON_PILL:
                return False
            self.in_prog += 1
            try:
                await self._process_task(running_actor, next_task, src_q)
            except ActorListenBreaker:
                return True
            finally:
                self.in_prog -= 1

    async def _start(self) -> ActorBase:
        """Starts an actor. A start cannot be interrupted, so a cancellation
        waits for it and stops the actor it produced."""
        start = asyncio.ensure_future(self.dist_api.start_actor(self.actor_partial))
        try:
            return await asyncio.shield(start)
        except asyncio.CancelledError:
            await asyncio.wait([start])
            if not start.cancelled() and start.exception() is None:
                await self._stop(start.result())
            raise

    async def _stop(self, running_actor: ActorBase):
        """Stops an actor; a cancellation waits for the stop to end."""
        stop = asyncio.ensure_future(self.dist_api.stop_actor(running_actor))
        try:
            await asyncio.shield(stop)
        except asyncio.CancelledError:
            await asyncio.wait([stop])
            raise
        except Exception as e:  # pragma: no cover
            self._log("actor stop failed", error=repr(e))

    async def _get_next_task(self):
        while True:
            await asyncio.wait(
                [self._task_queue.getting_task, self.poison_queue.getting_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if self.poison_queue.done():
                return self.poison_queue.pop(), self.poison_queue
            if self._task_queue.done():
                return self._task_queue.pop(), self._task_queue

    async def _process_task(
        self,
        running_actor: ActorBase,
        task: "SchedulerTask",
        source_queue: TaskQueue,
    ):
        try:
            if task.rate_costs:
                while True:
                    wait = self._rate_gate.try_consume(task.rate_costs)
                    if wait <= 0:
                        break
                    await asyncio.sleep(wait)
            future = self.dist_api.get_future(running_actor, task)
            if self._task_timeout is not None:
                out = await asyncio.wait_for(future, timeout=self._task_timeout)
            else:
                out = await future
            if isinstance(out, Exception):
                if isinstance(out, DistantException):
                    out = out.unwrap()
                raise out
            self._result_queue.put(TaskResult(out, True, source_queue))
        except ActorBroken as e:
            self._log("actor broke", error=repr(e))
            self._retry_or_report(task, source_queue, e)
            raise
        except ActorListenBreaker:
            self._task_queue.queue.put_nowait(task)
            raise
        except asyncio.TimeoutError:
            err = TimeoutError(
                f"task timed out after {self._task_timeout}s (actor={self.name})"
            )
            self._retry_or_report(task, source_queue, err)
            raise ActorListenBreaker("task_timeout")
        except self.dist_api.exception as e:
            self._log("remote task error", error=repr(e))
            self._retry_or_report(task, source_queue, self.dist_api.parse_exception(e))

    def _retry_or_report(self, task: "SchedulerTask", source_queue, err) -> None:
        task.fail_count += 1
        if task.fail_count > task.max_fails:
            self._result_queue.put(TaskResult(err, False, source_queue))
        else:
            self._task_queue.queue.put_nowait(task)

    def _log(self, msg, **kwargs):
        if self._debug:
            ctx = {
                "actor": self.name,
                "running": self.running_actor_count,
                "in_prog": self.in_prog,
                **kwargs,
            }
            logging.getLogger("atqo.actor_set").info(f"{msg} {ctx}")


@dataclass
class SchedulerTask:
    argument: Any
    actor: Optional[Union[type[ActorBase], str, partial, "ActorSlot"]] = None
    rate_costs: dict[str, int] = field(default_factory=dict)
    allowed_fail_count: int = 1

    def __post_init__(self):
        self.max_fails = self.allowed_fail_count
        self.fail_count = 0

    def __repr__(self) -> str:
        cls = getattr(self.actor, "__name__", self.actor)
        return f"Task({self.argument!r}, actor={cls})"


@dataclass
class TaskResult:
    value: Any
    is_ok: bool
    source_queue: "TaskQueue"
