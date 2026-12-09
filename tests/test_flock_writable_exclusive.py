"""Exclusive store locks open the lock file writable (NFS/EFS emulates flock
with byte-range locks and refuses a write lock on a read-only descriptor)."""
from __future__ import annotations

import os

import pytest

from ccx.store import root as store_root


@pytest.mark.parametrize("exclusive,create,writable", [
    (True, False, True),
    (True, True, True),
    (False, True, True),
    (False, False, False),
])
def test_lock_descriptor_mode(tmp_path, monkeypatch, exclusive, create, writable):
    lock = tmp_path / "x.lock"
    lock.touch(mode=0o600)
    os.chmod(lock, 0o600)
    seen = []
    real_open = os.open

    def spy(path, flags, *args, **kwargs):
        if path == "x.lock":
            seen.append(flags)
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(store_root.os, "open", spy)
    fd = real_open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        with store_root._flock_at(fd, "x.lock", exclusive=exclusive, create=create):
            pass
    finally:
        os.close(fd)
    (flags,) = seen
    assert (flags & os.O_ACCMODE == os.O_RDWR) is writable
    assert bool(flags & os.O_CREAT) is create
    assert flags & os.O_NOFOLLOW and flags & os.O_CLOEXEC
