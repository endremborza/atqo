import asyncio
import ctypes
import multiprocessing as mp
import os
import queue
import signal
import sys
import time
import traceback
from asyncio import Future, wrap_future
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from multiprocessing.managers import SyncManager
from threading import Thread
from typing import TYPE_CHECKING, Any, Callable, Optional

from .bases import ActorBase, DistAPIBase
from .exceptions import ActorBroken, DistantException
from .lock_stores import MpLockStore, ThreadLockStore

if TYPE_CHECKING:
    from .core import SchedulerTask  # pragma: no cover

# Poll interval for blocking queue reads, so a worker that died without
# answering is noticed promptly rather than blocking a get() forever; how long a
# worker may take to construct its actor before it counts as hung and is
# killed; and the grace a worker gets to stop its actor and exit, on poison when
# idle or on SIGTERM when busy, before it is force-killed.
_RESULT_POLL = 0.2
_WORKER_START_TIMEOUT = 120.0
_WORKER_STOP_GRACE = 5.0


class SyncAPI(DistAPIBase):
    pass


class MultiProcAPI(DistAPIBase):
    def __init__(self) -> None:
        mp.set_start_method("spawn", force=True)
        self.man = mp.Manager()
        self._lock_queue = self.man.Queue(2)
        self._lock_queue.put(self.man.Lock())
        self._filler = Thread(target=self._fill_lock_q, name="filler", daemon=True)
        self._filler.start()
        self._store = MpLockStore(self.man.Lock(), self.man.dict(), self._lock_queue)
        # starting and stopping a worker block for as long as the worker takes,
        # so they run here, concurrently, and the event loop keeps serving
        self._lifecycle = ThreadPoolExecutor(thread_name_prefix="atqo-lifecycle")

    async def start_actor(self, actor_creator) -> ActorBase:
        return await self._off_loop(MPActorWrap, actor_creator, self.man, self._store)

    async def stop_actor(self, actor: ActorBase) -> None:
        await self._off_loop(actor.stop)

    @staticmethod
    def get_future(actor: ActorBase, next_task: "SchedulerTask") -> Future:
        return wrap_future(actor.consume(next_task.argument))

    def join(self):
        self._lifecycle.shutdown(wait=False, cancel_futures=True)
        self.man.shutdown()
        # the filler unblocks (its manager calls raise) once the manager is
        # down; joining it keeps a stray thread from lingering past shutdown.
        self._filler.join(timeout=1)

    def _off_loop(self, fn: Callable, *args) -> Future:
        return asyncio.get_running_loop().run_in_executor(self._lifecycle, fn, *args)

    def _fill_lock_q(self):
        try:
            while True:
                _lock = self.man.Lock()
                self._lock_queue.put(_lock)
        except (EOFError, ConnectionResetError, BrokenPipeError, FileNotFoundError):
            pass


class MPActorWrap(ActorBase):
    def __init__(self, actor_creator, man: SyncManager, store):
        self._in_q = man.Queue(maxsize=1)
        self._out_q = man.Queue(maxsize=1)
        # Results are awaited on a thread using this wrap's own queue proxies.
        # A process that unpickles a fresh proxy of the same queue for every
        # task closes the connection all its proxies share once the cyclic GC
        # collects an earlier copy, breaking whichever call is in flight.
        self.pool = ThreadPoolExecutor(1)
        self._holds_task = False
        setup_q = mp.Queue()
        args = (actor_creator, self._in_q, self._out_q, setup_q, store)
        self.proc = mp.Process(target=_work_mp_actor, args=args)
        self.proc.start()
        # bounded so an actor that dies while constructing (e.g. an unpicklable
        # arg, an import blowing up) surfaces instead of hanging this get(),
        # and one that never finishes constructing is killed.
        try:
            res = _recv_or_worker_died(setup_q, self.proc.pid, _WORKER_START_TIMEOUT)
        except TimeoutError:
            self.proc.kill()
            self.proc.join(timeout=_WORKER_STOP_GRACE)
            raise
        if isinstance(res, Exception):
            self.proc.join(timeout=_WORKER_STOP_GRACE)
            raise res

    def consume(self, task_arg):
        return self.pool.submit(self._call, task_arg)

    def stop(self):
        try:
            if self.proc.is_alive():
                # a worker holding a task reads its queue again only once it is
                # done, so SIGTERM interrupts the task to stop the actor
                if self._holds_task:
                    self.proc.terminate()
                else:
                    self._in_q.put_nowait(DistArg(None, True))
                self.proc.join(timeout=_WORKER_STOP_GRACE)
        finally:
            if self.proc.is_alive():
                self.proc.kill()
                self.proc.join(timeout=_WORKER_STOP_GRACE)
            # safe now: a result wait blocked on a dead worker unblocks via the
            # liveness check in _call, so wait=True can't hang here.
            self.pool.shutdown(wait=True, cancel_futures=True)

    def _call(self, task_arg):
        self._holds_task = True
        try:
            self._in_q.put(DistArg(task_arg))
            out = _recv_or_worker_died(self._out_q, self.proc.pid)
        except (OSError, EOFError, RuntimeError) as e:
            raise ActorBroken(f"worker process {self.proc.pid}: {e!r}") from e
        except BaseException:
            # the worker never took the task, or answered what does not unpickle
            self._holds_task = False
            raise
        self._holds_task = False
        return out


@dataclass
class DistArg:
    arg: Any
    poison: bool = False


def _work_mp_actor(actor_cls, in_q, out_q, setup_q, store):
    _set_parent_death_signal()
    global _GLOBAL_LOCK_STORE
    _GLOBAL_LOCK_STORE = store
    try:
        actor: ActorBase = actor_cls()
    except Exception as e:
        setup_q.put(e)
        return
    signal.signal(signal.SIGTERM, lambda *_: _stop_and_exit(actor))
    setup_q.put(0)
    while True:
        arg: DistArg = in_q.get()
        if arg.poison:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            actor.stop()
            return
        try:
            res = actor.consume(arg.arg)
        except Exception as e:
            res = DistantException.wrap(e)
        out_q.put(res)


def _stop_and_exit(actor: ActorBase) -> None:  # pragma: no cover
    """A worker's SIGTERM: stop the actor, interrupting its task, and exit at
    once, so no handler in the task's code can keep the worker alive."""
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    code = 0
    try:
        actor.stop()
    except BaseException:
        traceback.print_exc()
        code = 1
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)


def _recv_or_worker_died(q, worker_pid: int, timeout: Optional[float] = None):
    """Block on ``q`` but give up if the worker process is gone, so a crashed
    worker (segfault, OOM, os._exit) surfaces as an error instead of an
    indefinite hang on a result that will never arrive; with ``timeout``, also
    once the worker has been silent that long."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        try:
            return q.get(timeout=_RESULT_POLL)
        except queue.Empty:
            if not _pid_alive(worker_pid):
                raise RuntimeError(
                    f"worker process {worker_pid} died without responding"
                ) from None
            if deadline is not None and time.monotonic() > deadline:
                raise TimeoutError(
                    f"worker process {worker_pid} gave no answer within {timeout}s"
                ) from None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # exists but not ours; treat as alive
        return True
    # The pid is in the table, but a worker that exited and hasn't been reaped
    # yet lingers as a zombie until stop() joins it — and stop() runs after the
    # result wait. os.kill(pid, 0) can't tell a zombie from a live process, so
    # check /proc; a zombie will never answer, so it's "dead" for our purposes.
    if sys.platform != "linux":  # pragma: no cover
        return True
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            state = f.read().rpartition(b")")[2].split()[0]
    except (FileNotFoundError, ProcessLookupError, OSError):
        return False
    return state != b"Z"


def _set_parent_death_signal():
    """Linux: have the kernel SIGKILL this worker if the parent dies, so an
    abruptly-killed scheduler (SIGKILL, crash) can't leak blocked workers that
    sit forever holding resources/ports."""
    if sys.platform != "linux":  # pragma: no cover
        return
    try:
        PR_SET_PDEATHSIG = 1
        ctypes.CDLL("libc.so.6", use_errno=True).prctl(PR_SET_PDEATHSIG, signal.SIGKILL)
        if os.getppid() == 1:  # parent already died before prctl ran
            os.kill(os.getpid(), signal.SIGKILL)  # pragma: no cover
    except Exception:  # pragma: no cover
        pass


try:
    _GLOBAL_LOCK_STORE
except NameError:
    _GLOBAL_LOCK_STORE = ThreadLockStore()


def get_lock(lock_id):
    return _GLOBAL_LOCK_STORE.get(lock_id)


def acquire_lock(lock_id):
    return _GLOBAL_LOCK_STORE.acquire(lock_id)
