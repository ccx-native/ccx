"""Opt-in host instance identity (CCX_INSTANCE_FILE).

VMs restored from one snapshot repeat PIDs and boot-relative start ticks. With
an instance ID, a PID/start recorded by another VM start never matches a
process here; without one, tokens are exactly the kernel's.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time

import pytest

from ccx.store import liveness as L
from ccx.system import oslayer

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux-only option")


@pytest.fixture
def instance(tmp_path, monkeypatch):
    """Switch this process to a given instance ID (None: variable unset)."""
    path = tmp_path / "instance"

    def use(value: str | None, raw: bytes | None = None):
        monkeypatch.setattr(oslayer, "_instance_cache", [])
        monkeypatch.setattr(oslayer, "_instance_mode_checked", set())
        if value is None and raw is None:
            monkeypatch.delenv(oslayer.INSTANCE_FILE_ENV, raising=False)
            return path
        monkeypatch.setenv(oslayer.INSTANCE_FILE_ENV, str(path))
        path.write_bytes(raw if raw is not None else value.encode() + b"\n")
        return path

    use(None)
    return use


def _bare_ticks(pid: int) -> str:
    raw = open(f"/proc/{pid}/stat", "rb").read()
    return raw.rsplit(b")", 1)[1].split()[19].decode()


def test_unset_keeps_the_kernel_token(instance):
    assert oslayer.read_instance_id() is None
    assert L.proc_start_token(os.getpid()) == _bare_ticks(os.getpid())


def test_set_suffixes_every_token_with_the_instance(instance):
    instance("vm-A")
    token = L.proc_start_token(os.getpid())
    assert token == _bare_ticks(os.getpid()) + "@vm-A"
    assert oslayer.kernel_start_part(token) == _bare_ticks(os.getpid())
    assert oslayer.valid_kernel_start_token(token)
    assert L.owned_process(os.getpid(), token) == "alive"


def test_another_instance_record_is_gone_even_for_the_same_pid_and_ticks(instance):
    """The snapshot case: same PID and ticks, different VM start."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        instance("vm-A")
        recorded = L.proc_start_token(child.pid)
        assert L.owned_pid_alive(child.pid, recorded)
        instance("vm-B")
        assert L.owned_process(child.pid, recorded) == "dead"
        assert not L.owned_pid_alive(child.pid, recorded)
    finally:
        child.kill()
        child.wait()


@pytest.mark.parametrize("record_with, read_with, presence", [
    (None, "vm-A", "dead"),
    ("vm-A", None, "unprovable"),  # can't judge a stamp without an ID: keep state
])
def test_mixed_records_never_match(instance, record_with, read_with, presence):
    instance(record_with)
    recorded = L.proc_start_token(os.getpid())
    instance(read_with)
    assert L.owned_process(os.getpid(), recorded) == presence


@pytest.mark.parametrize("raw", [
    b"", b"\n", b"two words", b"tab\tid", b"x" * (oslayer.INSTANCE_ID_MAX_BYTES + 1),
    "café".encode(), b"id\n\n",
])
def test_unusable_file_contents_are_refused(instance, raw):
    instance(None, raw=raw)
    with pytest.raises(oslayer.InstanceIdentityError):
        oslayer.read_instance_id()


def test_accepted_ids(instance):
    longest = "x" * oslayer.INSTANCE_ID_MAX_BYTES
    for value in ("a", "lease-7f3e:2026-12-10T08:00:00Z", longest):
        instance(value)
        assert oslayer.read_instance_id() == value
    instance(None, raw=b"no-newline")
    assert oslayer.read_instance_id() == "no-newline"


def test_missing_file_is_refused(instance, tmp_path, monkeypatch):
    monkeypatch.setenv(oslayer.INSTANCE_FILE_ENV, str(tmp_path / "absent"))
    with pytest.raises(oslayer.InstanceIdentityError, match="before running ccx"):
        oslayer.instance_id()


def test_cli_stops_with_a_clear_error_before_touching_the_root(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "CCX_ROOT"}
    env.update({oslayer.INSTANCE_FILE_ENV: str(tmp_path / "absent"),
                "CCX_ROOT": str(tmp_path / "root")})
    result = subprocess.run([sys.executable, "-B", "-m", "ccx", "list"],
                            env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 3
    assert "ccx unavailable: CCX_INSTANCE_FILE is set" in result.stderr
    assert not (tmp_path / "root").exists()


def test_valid_kernel_start_token_formats(instance):
    assert oslayer.valid_kernel_start_token("123")
    assert oslayer.valid_kernel_start_token("123@vm-A")
    for bad in ("", "123@", "123@a b", "x@vm", "@vm", "12a"):
        assert not oslayer.valid_kernel_start_token(bad)


def test_claude_provider_start_compares_the_kernel_part(instance):
    assert oslayer.provider_start_matches("123", "123@vm-A")
    assert oslayer.provider_start_matches(123, "123@vm-A", "linux:abc:pid:[1]")
    assert not oslayer.provider_start_matches("124", "123@vm-A")


def _watch(instance_path, interval=0.02):
    exited = threading.Event()
    codes = []

    def exit_now(code):
        codes.append(code)
        exited.set()

    watcher = oslayer.watch_instance(interval=interval, exit_now=exit_now)
    return watcher, exited, codes


def test_watch_is_off_without_an_instance(instance):
    assert oslayer.watch_instance(exit_now=lambda code: None) is None


def test_watch_keeps_running_while_the_id_is_unchanged(instance):
    path = instance("vm-A")
    _, exited, _ = _watch(path)
    assert not exited.wait(0.2)


@pytest.mark.parametrize("change", ["rewrite", "remove"])
def test_watch_exits_when_the_id_changes_or_disappears(instance, change):
    path = instance("vm-A")
    watcher, exited, codes = _watch(path)
    if change == "rewrite":
        path.write_text("vm-B\n")
    else:
        path.unlink()
    assert exited.wait(5)
    assert codes == [oslayer.INSTANCE_CHANGED_EXIT]
    watcher.join(5)
    assert not watcher.is_alive()


def _session_file(home, pid, **fields):
    path = home / "sessions" / f"{pid}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    value = {"pid": pid, "sessionId": "session-1234", "kind": "interactive",
             "status": "idle", "statusUpdatedAt": 1}
    value.update(fields)
    path.write_text(json.dumps(value))


@pytest.mark.parametrize("instance_value, started_offset, readable", [
    (None, -3600, True),      # unset: unchanged behaviour, even for an old file
    ("vm-B", -3600, False),   # an earlier VM's file for the same PID/ticks
    ("vm-B", None, False),    # no startedAt: cannot be shown to be this start's
    ("vm-B", 0.5, True),      # written after this process started
    ("vm-B", -0.3, True),     # within the /proc rounding slack
])
def test_claude_session_file_from_before_the_process_start_is_ignored_under_an_instance(
        instance, tmp_path, instance_value, started_offset, readable):
    instance(instance_value)
    pid = os.getpid()
    began = oslayer.process_started_at(pid)
    fields = {"procStart": _bare_ticks(pid)}
    if started_offset is not None:
        fields["startedAt"] = int((began + started_offset) * 1000)
    _session_file(tmp_path, pid, **fields)
    state = L.read_managed_claude_native_state(pid, "session-1234", claude_home=tmp_path)
    assert (state is not None) is readable


def test_claude_record_is_this_start_is_three_valued(instance):
    pid = os.getpid()
    began = oslayer.process_started_at(pid)
    assert L.claude_record_is_this_start({}, pid) is True  # unset: trusted as before
    instance("vm-B")
    assert L.claude_record_is_this_start({}, pid) is None
    assert L.claude_record_is_this_start({"startedAt": "1"}, pid) is None
    assert L.claude_record_is_this_start({"startedAt": int((began - 60) * 1000)}, pid) is False
    assert L.claude_record_is_this_start({"startedAt": int((began + 1) * 1000)}, pid) is True


def test_process_started_at_matches_a_fresh_process():
    before = time.time()
    child = subprocess.Popen(["sleep", "30"])
    try:
        began = oslayer.process_started_at(child.pid)
        assert began is not None and before - 0.5 <= began <= time.time() + 0.5
    finally:
        child.kill()
        child.wait()


@pytest.mark.parametrize("value", ["", "relative/instance", "instance"])
def test_the_file_path_must_be_absolute(instance, monkeypatch, value):
    monkeypatch.setenv(oslayer.INSTANCE_FILE_ENV, value)
    with pytest.raises(oslayer.InstanceIdentityError, match="absolute path"):
        oslayer.instance_id()


def test_fast_hook_relay_checks_the_instance_before_the_store(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "CCX_ROOT"}
    env.update({oslayer.INSTANCE_FILE_ENV: str(tmp_path / "absent"),
                "CCX_ROOT": str(tmp_path / "root")})
    result = subprocess.run(
        [sys.executable, "-B", "-m", "ccx", "hooks-relay",
         "aaaaaaaa-1234-4000-8000-000000000001", "Stop"],
        env=env, capture_output=True, text=True, timeout=60, input="{}")
    assert result.returncode == 3
    assert "ccx unavailable: CCX_INSTANCE_FILE is set" in result.stderr
    assert not (tmp_path / "root").exists()


def test_instance_changed_needs_two_disagreeing_reads(instance, monkeypatch):
    path = instance("vm-A")
    assert oslayer.instance_id() == "vm-A"
    assert oslayer.instance_changed() is None
    reads = iter(["", "vm-A"])

    def read(_path=None):
        value = next(reads)
        if value == "":
            raise oslayer.InstanceIdentityError("empty")
        return value

    original = oslayer.read_instance_id
    monkeypatch.setattr(oslayer, "read_instance_id", read)
    assert oslayer.instance_changed() is None  # one half-written read
    monkeypatch.setattr(oslayer, "read_instance_id", original)
    path.write_text("vm-B\n")
    assert "now names instance 'vm-B'" in oslayer.instance_changed()


def test_a_stalled_log_write_cannot_hold_the_exit(monkeypatch):
    release = threading.Event()
    exited = threading.Event()

    class StuckStream:
        def write(self, _text):
            release.wait(30)

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stderr", StuckStream())
    worker = threading.Thread(
        target=oslayer.exit_for_changed_instance,
        args=("test", lambda code: exited.set()), daemon=True)
    worker.start()
    try:
        assert exited.wait(5)
    finally:
        release.set()
        worker.join(5)


def test_a_stale_process_stops_before_judging_any_process(instance, monkeypatch):
    """E.g. an rpc --serve child in flight when the snapshot was taken."""
    path = instance("vm-A")
    recorded = L.proc_start_token(os.getpid())
    assert L.owned_process(os.getpid(), recorded) == "alive"

    class Exited(Exception):
        pass

    def exit_now(reason, exit_now=None):
        raise Exited(reason)

    monkeypatch.setattr(oslayer, "exit_for_changed_instance", exit_now)
    path.write_text("vm-B\n")
    with pytest.raises(Exited, match="now names instance 'vm-B'"):
        L.owned_process(os.getpid(), recorded)


def test_a_start_time_taken_at_spawn_survives_a_later_clock_step(instance, tmp_path, monkeypatch):
    instance("vm-B")
    pid = os.getpid()
    began = oslayer.process_started_at(pid)
    _session_file(tmp_path, pid, procStart=_bare_ticks(pid), startedAt=int((began + 0.2) * 1000))
    # The wall clock is stepped 30 s forward after Claude wrote its record.
    monkeypatch.setattr(oslayer, "process_started_at", lambda _pid: began + 30)
    assert L.read_managed_claude_native_state(pid, "session-1234", claude_home=tmp_path) is None
    assert L.read_managed_claude_native_state(
        pid, "session-1234", claude_home=tmp_path, began=began) is not None


def _initialized_root(tmp_path):
    from ccx.store.root import initialize_empty_root
    root = tmp_path / "root"
    root.mkdir(mode=0o700)
    initialize_empty_root(root)
    return root


def test_a_store_used_with_an_instance_refuses_processes_without_one(instance, tmp_path, monkeypatch):
    from ccx.store.root import GenerationUnavailable, require_ccx_active
    root = _initialized_root(tmp_path)
    require_ccx_active(root)  # unset, unmarked: as before
    assert not (root / oslayer.INSTANCE_MODE_MARKER).exists()
    instance("vm-A")
    require_ccx_active(root)
    assert (root / oslayer.INSTANCE_MODE_MARKER).is_file()
    instance(None)
    with pytest.raises(GenerationUnavailable, match="this store is used with CCX_INSTANCE_FILE"):
        require_ccx_active(root)
    (root / oslayer.INSTANCE_MODE_MARKER).unlink()  # switched off by hand
    store = require_ccx_active(root)
    # A store opened before the marker appeared refuses on its next check.
    (root / oslayer.INSTANCE_MODE_MARKER).write_text("")
    with pytest.raises(GenerationUnavailable, match="this store is used with"):
        store.revalidate()


def test_the_marker_is_found_through_a_home_relative_root(instance, tmp_path, monkeypatch):
    from ccx.store.root import GenerationUnavailable, require_ccx_active
    root = _initialized_root(tmp_path)
    (root / oslayer.INSTANCE_MODE_MARKER).write_text("")
    monkeypatch.setenv("HOME", str(tmp_path))
    with pytest.raises(GenerationUnavailable, match="this store is used with"):
        require_ccx_active("~/root")


def test_the_cli_without_the_variable_refuses_a_marked_store(tmp_path):
    root = _initialized_root(tmp_path)
    (root / oslayer.INSTANCE_MODE_MARKER).write_text("")
    env = {k: v for k, v in os.environ.items()
           if k not in {"CCX_ROOT", oslayer.INSTANCE_FILE_ENV}}
    env["CCX_ROOT"] = str(root)
    result = subprocess.run([sys.executable, "-B", "-m", "ccx", "list"],
                            env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode != 0
    assert "this store is used with CCX_INSTANCE_FILE" in result.stderr


def test_claude_workers_inherit_the_instance_file(instance):
    from ccx.claude.host.session import worker_env
    path = str(instance("vm-A"))
    assert worker_env()[oslayer.INSTANCE_FILE_ENV] == path


def test_a_stamped_record_with_other_ticks_is_dead_without_the_id(instance):
    ticks = _bare_ticks(os.getpid())
    assert L.owned_process(os.getpid(), f"{int(ticks) + 1}@vm-A") == "dead"
