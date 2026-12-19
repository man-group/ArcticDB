"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import importlib.util
import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

import pytest

_WARM_PYTEST = Path(__file__).resolve().parent / "warm_pytest.py"
_REPO_ROOT = _WARM_PYTEST.parent.parent
_WARM_SPEC = importlib.util.spec_from_file_location("warm_pytest_under_test", _WARM_PYTEST)
assert _WARM_SPEC is not None and _WARM_SPEC.loader is not None
warm_pytest_mod = importlib.util.module_from_spec(_WARM_SPEC)
_WARM_SPEC.loader.exec_module(warm_pytest_mod)

pytestmark = pytest.mark.skipif(
    not (hasattr(os, "fork") and hasattr(os, "getuid")),
    reason="warm_pytest forkserver is Unix-only",
)


def _run_cli(args, *, cwd, env=None):
    return subprocess.run(
        [sys.executable, str(_WARM_PYTEST), *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _short_sock_path(name: str = "wp.sock") -> Path:
    # Keep Unix domain socket path well below macOS's 104-byte sun_path limit.
    sock_dir = Path(tempfile.mkdtemp(prefix="adb-wptest-"))
    os.chmod(sock_dir, 0o700)
    return sock_dir / name


def test_warm_pytest_lifecycle_reload_exit_codes_and_watch_restart(tmp_path):
    sock = _short_sock_path()
    watched_so = tmp_path / "fake_arcticdb_ext.so"
    watched_so.write_bytes(b"v1-binary")

    helper_mod = tmp_path / "sample_helper.py"
    helper_mod.write_text("VALUE = 1\n")

    test_file = tmp_path / "test_sample_warm.py"
    test_file.write_text(textwrap.dedent("""
            import os
            import sample_helper

            def test_pass():
                assert sample_helper.VALUE == int(os.environ.get("EXPECTED_VALUE", "1"))

            def test_fail():
                assert sample_helper.VALUE == 999
            """))

    common = ["--socket", str(sock), "--no-preload-arcticdb", "--watch", str(watched_so)]

    try:
        # 1. Status reports not running before startup.
        st_before = _run_cli(["status", *common], cwd=tmp_path)
        assert st_before.returncode == 1
        assert json.loads(st_before.stdout)["running"] is False

        # 2. First run starts daemon and runs passing test; socket permissions are 0600.
        env = os.environ.copy()
        env["EXPECTED_VALUE"] = "1"
        r1 = _run_cli(["run", *common, "-q", "-k", "test_pass", str(test_file)], cwd=tmp_path, env=env)
        assert r1.returncode == 0, r1.stdout + r1.stderr
        assert "1 passed" in r1.stdout
        assert stat.S_IMODE(os.lstat(sock).st_mode) == 0o600

        st1 = _run_cli(["status", *common], cwd=tmp_path)
        assert st1.returncode == 0
        info1 = json.loads(st1.stdout)
        assert info1["running"] is True
        assert info1["runs"] == 1
        assert info1["stale"] is False
        pid1 = info1["pid"]

        # 3. Failing test propagates pytest's non-zero exit code without killing daemon.
        r_fail = _run_cli(["run", *common, "-q", "-k", "test_fail", str(test_file)], cwd=tmp_path, env=env)
        assert r_fail.returncode == 1, r_fail.stdout + r_fail.stderr
        assert "1 failed" in r_fail.stdout

        # 4. Editing a Python module is picked up immediately on the next run (zero stale code) by the SAME daemon.
        helper_mod.write_text("VALUE = 200\n")
        env["EXPECTED_VALUE"] = "200"
        r2 = _run_cli(["run", *common, "-q", "-k", "test_pass", str(test_file)], cwd=tmp_path, env=env)
        assert r2.returncode == 0, r2.stdout + r2.stderr
        assert "1 passed" in r2.stdout
        assert "PytestAssertRewriteWarning" not in r2.stdout + r2.stderr

        st2 = _run_cli(["status", *common], cwd=tmp_path)
        assert st2.returncode == 0
        info2 = json.loads(st2.stdout)
        assert info2["pid"] == pid1
        assert info2["runs"] == 3

        # 5. Modifying the watched binary triggers automatic daemon recycle (new PID) transparently.
        watched_so.write_bytes(b"v2-rebuilt-binary")
        future_ns = os.stat(watched_so).st_mtime_ns + 2_000_000_000
        os.utime(watched_so, ns=(future_ns, future_ns))

        st_stale = _run_cli(["status", *common], cwd=tmp_path)
        assert st_stale.returncode == 0
        assert json.loads(st_stale.stdout)["stale"] is True

        r3 = _run_cli(["run", *common, "-q", "-k", "test_pass", str(test_file)], cwd=tmp_path, env=env)
        assert r3.returncode == 0, r3.stdout + r3.stderr
        assert "1 passed" in r3.stdout

        st3 = _run_cli(["status", *common], cwd=tmp_path)
        assert st3.returncode == 0
        info3 = json.loads(st3.stdout)
        assert info3["pid"] != pid1
        assert info3["stale"] is False
        assert info3["runs"] == 1

        # 6. Stop cleanly terminates the daemon and removes the socket.
        r_stop = _run_cli(["stop", *common], cwd=tmp_path)
        assert r_stop.returncode == 0
        assert json.loads(r_stop.stdout)["stopped"] is True
        assert not sock.exists()

        st_after = _run_cli(["status", *common], cwd=tmp_path)
        assert st_after.returncode == 1
        assert json.loads(st_after.stdout)["running"] is False
    finally:
        _run_cli(["stop", *common], cwd=tmp_path)
        for p in (sock, sock.with_suffix(".lock"), sock.with_suffix(".daemon.lock"), sock.with_suffix(".log")):
            try:
                p.unlink()
            except OSError:
                pass
        try:
            sock.parent.rmdir()
        except OSError:
            pass


def test_warm_pytest_idle_timeout_auto_shuts_down(tmp_path):
    sock = _short_sock_path(name="idle.sock")
    test_file = tmp_path / "test_idle.py"
    test_file.write_text("def test_ok():\n    assert True\n")
    common = ["--socket", str(sock), "--no-preload-arcticdb", "--idle-timeout", "0.5"]
    try:
        r = _run_cli(["run", *common, "-q", str(test_file)], cwd=tmp_path)
        assert r.returncode == 0, r.stdout + r.stderr
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and sock.exists():
            time.sleep(0.05)
        assert not sock.exists()
        st = _run_cli(["status", *common], cwd=tmp_path)
        assert st.returncode == 1
    finally:
        _run_cli(["stop", *common], cwd=tmp_path)
        for p in (sock, sock.with_suffix(".lock"), sock.with_suffix(".daemon.lock"), sock.with_suffix(".log")):
            try:
                p.unlink()
            except OSError:
                pass
        try:
            sock.parent.rmdir()
        except OSError:
            pass


def test_warm_pytest_watch_includes_python_common_dev_and_exit_code_norm(tmp_path):
    fake_repo = tmp_path / "repo"
    build_dir = fake_repo / "cpp" / "out" / "dev"
    py_dir = fake_repo / "python"
    build_dir.mkdir(parents=True)
    py_dir.mkdir(parents=True)
    ext_target = build_dir / "arcticdb_ext.cpython-311-darwin.so"
    core_lib = build_dir / "libarcticdb_core_dev.dylib"
    py_common_lib = build_dir / "libarcticdb_python_common_dev.dylib"
    for p in (ext_target, core_lib, py_common_lib):
        p.write_bytes(b"stub")
    (py_dir / "arcticdb_ext.cpython-311-darwin.so").symlink_to(ext_target)

    watched = warm_pytest_mod.discover_watch_paths(fake_repo, preload_arcticdb=True)
    assert core_lib in watched
    assert py_common_lib in watched
    assert warm_pytest_mod._normalize_wait_exit_code(signal.SIGSEGV) == 128 + int(signal.SIGSEGV)


def test_warm_pytest_preload_arcticdb_runs_real_lmdb_test(tmp_path):
    python_dir = _REPO_ROOT / "python"
    if not list(python_dir.glob("arcticdb_ext*.so")):
        pytest.skip("arcticdb_ext not built in python/")

    sock = _short_sock_path(name="adb.sock")
    common = ["--socket", str(sock), "--preload-arcticdb", "--repo-root", str(_REPO_ROOT)]
    env = os.environ.copy()
    env["ARCTICDB_EXTENDED_MARKS"] = "0"
    env["ARCTICDB_LMDBStorage_ExtraFlags_int"] = "327680"
    try:
        r = _run_cli(
            ["run", *common, "-q", "tests/unit/arcticdb/test_write_read.py"],
            cwd=python_dir,
            env=env,
        )
        assert r.returncode == 0, r.stdout + r.stderr
        assert "passed" in r.stdout
        assert "PytestAssertRewriteWarning" not in r.stdout + r.stderr

        st = _run_cli(["status", *common], cwd=python_dir, env=env)
        assert st.returncode == 0
        info = json.loads(st.stdout)
        assert "arcticdb_ext" in info["preloaded"]
        assert "pytest" in info["preloaded"]
    finally:
        _run_cli(["stop", *common], cwd=python_dir, env=env)
        for p in (sock, sock.with_suffix(".lock"), sock.with_suffix(".daemon.lock"), sock.with_suffix(".log")):
            try:
                p.unlink()
            except OSError:
                pass
        try:
            sock.parent.rmdir()
        except OSError:
            pass
