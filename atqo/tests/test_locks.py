import multiprocessing as mp
import os
import threading
import uuid
from pathlib import Path

import pytest

from atqo import FileLock, acquire_lock, get_lock

_SPAWN = mp.get_context("spawn")


def _takes(name: str) -> bool:
    lock = get_lock(name)
    taken = lock.acquire(blocking=False)
    if taken:
        lock.release()
    return taken


def _hold_and_exit(lock: FileLock) -> None:  # pragma: no cover
    lock.acquire()
    os._exit(0)


def _in_another_process(fn, *args):
    with _SPAWN.Pool(1) as pool:
        return pool.apply(fn, args)


def test_a_held_named_lock_keeps_out_another_process_until_released():
    name = f"atqo-test-{uuid.uuid4()}"
    lock = acquire_lock(name)
    assert not _in_another_process(_takes, name)
    lock.release()
    assert _in_another_process(_takes, name)


def test_a_lock_is_released_when_its_holder_dies(tmp_path: Path):
    lock = FileLock(tmp_path / "beside" / "data.lock")
    holder = _SPAWN.Process(target=_hold_and_exit, args=(lock,))
    holder.start()
    holder.join()
    assert lock.acquire(blocking=False)
    lock.release()


def test_threads_sharing_a_lock_exclude_each_other(tmp_path: Path):
    lock = FileLock(tmp_path / "beside" / "shared.lock")
    taken = []

    def take():
        taken.append(lock.acquire(blocking=False))
        if taken[-1]:
            lock.release()

    with lock:
        thread = threading.Thread(target=take)
        thread.start()
        thread.join()
    thread = threading.Thread(target=take)
    thread.start()
    thread.join()
    assert taken == [False, True]
    with pytest.raises(RuntimeError):
        lock.release()
