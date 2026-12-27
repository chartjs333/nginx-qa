"""Local-host background ownership. Never unlink a lock file while in use.

The kernel releases the lock if the owner exits, including SIGKILL. This is
not a time-based distributed lease: all processes must use the same local
filesystem, and a live but wedged owner deliberately remains fenced.
"""
from __future__ import annotations

import errno
import os
from pathlib import Path
import weakref

_LOCKS = weakref.WeakSet()

def _after_fork():
    for lock in list(_LOCKS):
        lock.release()

if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


class ProcessLeaderLock:
    def __init__(self, path):
        self.path = Path(path)
        self._fd = None
        self._pid = None
        _LOCKS.add(self)

    @property
    def owned(self):
        return self._fd is not None and self._pid == os.getpid()

    def try_acquire(self):
        if self.owned:
            return True
        if self._fd is not None:
            # A fork inherited the descriptor. Close without unlocking the
            # parent's shared open-file description.
            os.close(self._fd)
            self._fd = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            if os.name == "nt":
                import msvcrt
                # Windows byte-range locking also works beyond EOF.
                try:
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    os.close(fd)
                    return False
            else:
                import fcntl
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    os.close(fd)
                    return False
        except BaseException:
            os.close(fd)
            raise
        self._fd, self._pid = fd, os.getpid()
        return True

    def release(self):
        fd, self._fd = self._fd, None
        if fd is None:
            return
        # Normal close releases OS lock. Explicit unlock is unnecessary and
        # would risk unlocking the parent when this object survived a fork.
        os.close(fd)
        self._pid = None
