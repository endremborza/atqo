"""Locks that exclude every thread and process of the machine.

A lock is an ``flock`` on a lock file, taken on a descriptor each acquire opens,
so two holders keep each other out whether they share the lock object, only a
process, or nothing; the kernel drops it when its holder exits, however it
exits. A lock file is never deleted, since deleting one under a waiter would
let two holders in. A named lock's file sits in ``LOCK_DIR``, which the login
session's runtime directory holds when there is one: processes share a named
lock when they agree on it, and a lock that has to hold for whatever touches a
path is a ``FileLock`` on a file beside it.
"""

import fcntl
import hashlib
import os
import tempfile
from pathlib import Path

LOCK_DIR = (
    Path(os.environ["XDG_RUNTIME_DIR"]) / "atqo"
    if os.environ.get("XDG_RUNTIME_DIR")
    else Path(tempfile.gettempdir()) / f"atqo-{os.getuid()}"
)


class FileLock:
    """An exclusive lock on the file at ``path``, which it creates, with its
    directory, as needed. Threads may share one; it pickles unheld."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self._fd: int | None = None

    def acquire(self, blocking: bool = True) -> bool:
        """Take the lock, waiting for its holder unless ``blocking`` is false;
        whether it was taken."""
        fd = self._open()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
            self._fd, fd = fd, None
        except BlockingIOError:
            return False
        finally:
            if fd is not None:
                os.close(fd)
        return True

    def release(self) -> None:
        fd, self._fd = self._fd, None
        if fd is None:
            raise RuntimeError(f"release of {self.path}, which is not held")
        os.close(fd)

    def __enter__(self) -> "FileLock":
        self.acquire()
        return self

    def __exit__(self, *_) -> None:
        self.release()

    def __reduce__(self):
        return FileLock, (self.path,)

    def _open(self) -> int:
        try:
            return os.open(self.path, os.O_RDWR | os.O_CREAT, 0o666)
        except FileNotFoundError:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            return os.open(self.path, os.O_RDWR | os.O_CREAT, 0o666)


def get_lock(name: str) -> FileLock:
    """The lock ``name`` stands for, the same in every process sharing
    ``LOCK_DIR``; any string is a name."""
    digest = hashlib.blake2b(name.encode(), digest_size=16).hexdigest()
    return FileLock(LOCK_DIR / f"{digest}.lock")


def acquire_lock(name: str) -> FileLock:
    lock = get_lock(name)
    lock.acquire()
    return lock
