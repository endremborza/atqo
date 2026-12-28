import asyncio
import contextlib
import ctypes
import faulthandler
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
from typing import TYPE_CHECKING, Any, Callable, Optional

from .bases import ActorBase, DistAPIBase
from .exceptions import ActorBroken, DistantException

if TYPE_CHECKING:
    from .core import SchedulerTask  # pragma: no cover

# Poll interval for blocking queue reads, so a worker that died without
# answering is noticed promptly rather than blocking a get() forever; how long a
# worker may take to construct its actor before it counts as hung and is
# killed; the grace a worker gets to stop its actor and exit before its
# scheduler kills it with its process group; and the later deadline at which a
# worker kills its group itself, so a scheduler still there always kills first.
_RESULT_POLL = 0.2
_WORKER_START_TIMEOUT = 120.0
_WORKER_STOP_GRACE = 5.0
_WORKER_EXIT_DEADLINE = 2 * _WORKER_STOP_GRACE


class SyncAPI(DistAPIBase):
    pass


class MultiProcAPI(DistAPIBase):
    def __init__(self) -> None:
        mp.set_start_method("spawn", force=True)
        # starting and stopping a worker block for as long as the worker takes,
        # so they run here, concurrently, and the event loop keeps serving. The
        # manager starts here too: a process is signalled when the thread that
        # started it exits (_set_parent_death_signal), and these live until join
        self._lifecycle = ThreadPoolExecutor(thread_name_prefix="atqo-lifecycle")
        self.man = self._lifecycle.submit(_start_manager).result()

    async def start_actor(self, actor_creator) -> ActorBase:
        return await self._off_loop(MPActorWrap, actor_creator, self.man)

    async def stop_actor(self, actor: ActorBase) -> None:
        await self._off_loop(actor.stop)

    @staticmethod
    def get_future(actor: ActorBase, next_task: "SchedulerTask") -> Future:
        return wrap_future(actor.consume(next_task.argument))

    def join(self):
        self._lifecycle.shutdown(wait=False, cancel_futures=True)
        self.man.shutdown()

    def _off_loop(self, fn: Callable, *args) -> Future:
        return asyncio.get_running_loop().run_in_executor(self._lifecycle, fn, *args)


class MPActorWrap(ActorBase):
    def __init__(self, actor_creator, man: SyncManager):
        self._in_q = man.Queue(maxsize=1)
        self._out_q = man.Queue(maxsize=1)
        # Results are awaited on a thread using this wrap's own queue proxies.
        # A process that unpickles a fresh proxy of the same queue for every
        # task closes the connection all its proxies share once the cyclic GC
        # collects an earlier copy, breaking whichever call is in flight.
        self.pool = ThreadPoolExecutor(1)
        self._holds_task = False
        setup_q = mp.Queue()
        args = (actor_creator, self._in_q, self._out_q, setup_q)
        self.proc = mp.Process(target=_work_mp_actor, args=args)
        self.proc.start()
        # bounded so an actor that dies while constructing (e.g. an unpicklable
        # arg, an import blowing up) surfaces instead of hanging this get(),
        # and one that never finishes constructing is killed.
        try:
            res = _recv_or_worker_died(setup_q, self.proc.pid, _WORKER_START_TIMEOUT)
        except TimeoutError:
            self._kill()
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
                self._kill()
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

    def _kill(self) -> None:
        """Kills the worker and everything in its process group, which holds
        what its actor started unless that left the group."""
        if sys.platform != "win32":
            # no group yet if the worker has not made it
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.proc.pid, signal.SIGKILL)
        self.proc.kill()
        self.proc.join(timeout=_WORKER_STOP_GRACE)


@dataclass
class DistArg:
    arg: Any
    poison: bool = False


def _start_manager() -> SyncManager:
    man = SyncManager()
    man.start(_set_parent_death_signal)
    return man


def _work_mp_actor(actor_cls, in_q, out_q, setup_q):
    """A worker's life. However it ends, by poison, SIGTERM, the manager going
    away or an exception, the actor's stop runs, within ``_WORKER_EXIT_DEADLINE``."""
    if sys.platform != "win32":
        os.setpgid(0, 0)
    _set_parent_death_signal()
    terminated = False

    def defer_stop(*_) -> None:  # pragma: no cover
        nonlocal terminated
        terminated = True
        _arm_exit_deadline()

    # a SIGTERM while the actor is built waits for it, so what it starts stops
    signal.signal(signal.SIGTERM, defer_stop)
    try:
        actor: ActorBase = actor_cls()
    except Exception as e:
        setup_q.put(e)
        return
    signal.signal(signal.SIGTERM, lambda *_: _stop_and_exit(actor))
    if terminated:  # pragma: no cover
        _stop_and_exit(actor)
    setup_q.put(0)
    try:
        while not (arg := in_q.get()).poison:
            try:
                res = actor.consume(arg.arg)
            except Exception as e:
                res = DistantException.wrap(e)
            out_q.put(res)
    except (EOFError, OSError):
        pass  # the manager is gone, and the scheduler with it
    finally:
        _stop(actor)
    _disarm_exit_deadline()


def _stop_and_exit(actor: ActorBase) -> None:  # pragma: no cover
    """A worker's SIGTERM: stop the actor, interrupting its task, and exit at
    once, so no handler in the task's code can keep the worker alive."""
    code = 0
    try:
        _stop(actor)
    except BaseException:
        traceback.print_exc()
        code = 1
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(code)


def _stop(actor: ActorBase) -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    _arm_exit_deadline()
    actor.stop()


def _arm_exit_deadline() -> None:
    """At ``_WORKER_EXIT_DEADLINE`` the worker kills its process group, itself
    and what its actor started with it, so a stop that hangs cannot outlive a
    scheduler gone away. A worker stuck where Python cannot run that handler is
    ended alone ``_WORKER_STOP_GRACE`` later by faulthandler's watchdog, a C
    thread that needs no GIL."""
    backstop = _WORKER_EXIT_DEADLINE + _WORKER_STOP_GRACE
    faulthandler.dump_traceback_later(backstop, exit=True)
    if sys.platform == "win32":  # pragma: no cover
        return
    signal.signal(signal.SIGALRM, lambda *_: os.killpg(0, signal.SIGKILL))
    signal.setitimer(signal.ITIMER_REAL, _WORKER_EXIT_DEADLINE)


def _disarm_exit_deadline() -> None:
    faulthandler.cancel_dump_traceback_later()
    if sys.platform != "win32":
        signal.setitimer(signal.ITIMER_REAL, 0)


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
    """Linux: have the kernel SIGTERM this process once the thread that started
    it exits, which for a lifecycle thread is at ``MultiProcAPI.join`` or when
    the scheduler's process dies (SIGKILL, crash). A worker then stops its
    actor, and nothing outlives the scheduler holding resources or ports."""
    if sys.platform != "linux":  # pragma: no cover
        return
    try:
        PR_SET_PDEATHSIG = 1
        ctypes.CDLL("libc.so.6", use_errno=True).prctl(PR_SET_PDEATHSIG, signal.SIGTERM)
        parent = mp.parent_process()
        if parent is not None and os.getppid() != parent.pid:  # pragma: no cover
            os.kill(os.getpid(), signal.SIGTERM)  # the parent died before prctl
    except Exception:  # pragma: no cover
        pass
