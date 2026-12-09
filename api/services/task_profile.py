"""Exclusive ownership of a persistent Chromium profile throughout a managed run."""

import os
import socket
from contextlib import contextmanager
from pathlib import Path


class ProfileBusy(Exception):
    pass


@contextmanager
def locked_profile(path):
    # Windows keeps Chromium's native profile lock. ECS workers also share this host-side flock.
    if os.name != "posix":
        yield
        return
    import fcntl

    directory = Path(path)
    with (directory / ".mediacrawler.lock").open("a+") as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ProfileBusy() from None
        guard.seek(0)
        previous = guard.read().strip()
        lock = directory / "SingletonLock"
        if previous and lock.is_symlink():
            # Chromium leaves a host-PID symlink after SIGKILL. Only clean a managed previous owner.
            host, sep, pid = os.readlink(lock).rpartition("-")
            if host != previous or not sep or not pid.isdecimal():
                raise ProfileBusy()
            if host == socket.gethostname() and Path("/proc", pid).exists():
                raise ProfileBusy()
            for name in ("SingletonLock", "SingletonSocket", "SingletonCookie"):
                link = directory / name
                if link.is_symlink():
                    link.unlink()
        guard.seek(0)
        guard.truncate()
        guard.write(socket.gethostname())
        guard.flush()
        yield
