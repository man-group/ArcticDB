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
import threading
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


def _assert_real_lmdb_preload_mode(*, sock_name: str, preload_arcticdb_py: bool) -> dict:
    python_dir = _REPO_ROOT / "python"
    if not list(python_dir.glob("arcticdb_ext*.so")):
        pytest.skip("arcticdb_ext not built in python/")

    sock = _short_sock_path(name=sock_name)
    common = ["--socket", str(sock), "--preload-arcticdb", "--repo-root", str(_REPO_ROOT)]
    if preload_arcticdb_py:
        common.append("--preload-arcticdb-py")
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
        return json.loads(st.stdout)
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


def test_warm_pytest_preload_arcticdb_runs_real_lmdb_test(tmp_path):
    info = _assert_real_lmdb_preload_mode(sock_name="adb.sock", preload_arcticdb_py=False)
    assert "arcticdb_ext" in info["preloaded"]
    assert "pytest" in info["preloaded"]
    assert info["preload_arcticdb_py"] is False


def _cleanup_sock_files(sock: Path) -> None:
    for p in (sock, sock.with_suffix(".lock"), sock.with_suffix(".daemon.lock"), sock.with_suffix(".log")):
        try:
            p.unlink()
        except OSError:
            pass
    try:
        sock.parent.rmdir()
    except OSError:
        pass


def test_warm_pytest_preload_py_flag_parsing_and_mode_separation(tmp_path):
    ns_default, extra_default = warm_pytest_mod._parse_cli(["run", "-q", "tests/foo.py"])
    assert ns_default.preload_arcticdb is True
    assert ns_default.preload_arcticdb_py is False
    assert extra_default == ["-q", "tests/foo.py"]

    ns_py, extra_py = warm_pytest_mod._parse_cli(["run", "--preload-arcticdb-py", "-q", "tests/foo.py"])
    assert ns_py.preload_arcticdb is True
    assert ns_py.preload_arcticdb_py is True
    assert extra_py == ["-q", "tests/foo.py"]

    ns_no_py, _ = warm_pytest_mod._parse_cli(["run", "--no-preload-arcticdb-py", "tests/foo.py"])
    assert ns_no_py.preload_arcticdb_py is False

    sock_default = warm_pytest_mod.default_socket_path(tmp_path, sys.executable, True, preload_arcticdb_py=False)
    sock_preload_py = warm_pytest_mod.default_socket_path(tmp_path, sys.executable, True, preload_arcticdb_py=True)
    assert sock_default != sock_preload_py


def test_warm_pytest_preload_py_watch_discovery_and_fingerprint(tmp_path):
    fake_repo = tmp_path / "repo"
    adb_pkg = fake_repo / "python" / "arcticdb"
    sub_pkg = adb_pkg / "subpkg"
    pycache = adb_pkg / "__pycache__"
    tests_dir = fake_repo / "python" / "tests"
    for d in (sub_pkg, pycache, tests_dir):
        d.mkdir(parents=True)

    init_py = adb_pkg / "__init__.py"
    sub_py = sub_pkg / "mod.py"
    pkg_so = adb_pkg / "extra.so"
    cached_pyc = pycache / "__init__.cpython-311.pyc"
    conftest_py = tests_dir / "conftest.py"
    for p, content in (
        (init_py, "VALUE = 1\n"),
        (sub_py, "X = 2\n"),
        (pkg_so, "so"),
        (cached_pyc, "pyc"),
        (conftest_py, "# conftest\n"),
    ):
        p.write_text(content)

    watched_default = warm_pytest_mod.discover_watch_paths(fake_repo, preload_arcticdb=False, preload_arcticdb_py=False)
    assert init_py not in watched_default
    assert conftest_py not in watched_default

    watched_py = warm_pytest_mod.discover_watch_paths(fake_repo, preload_arcticdb=False, preload_arcticdb_py=True)
    assert init_py in watched_py
    assert sub_py in watched_py
    assert pkg_so in watched_py
    assert conftest_py in watched_py
    assert cached_pyc not in watched_py

    fp1 = warm_pytest_mod.compute_watch_fingerprint(fake_repo, preload_arcticdb=False, preload_arcticdb_py=True)
    sub_py.write_text("X = 2000\n")
    fp2 = warm_pytest_mod.compute_watch_fingerprint(fake_repo, preload_arcticdb=False, preload_arcticdb_py=True)
    assert fp1 != fp2


def test_warm_pytest_preload_py_auto_recycles_on_py_and_conftest_edits(tmp_path):
    fake_repo = tmp_path / "repo"
    adb_pkg = fake_repo / "python" / "arcticdb"
    tests_dir = fake_repo / "python" / "tests"
    adb_pkg.mkdir(parents=True)
    tests_dir.mkdir(parents=True)

    init_py = adb_pkg / "__init__.py"
    init_py.write_text("VALUE = 1\n")
    conftest_py = tests_dir / "conftest.py"
    conftest_py.write_text("CONFTEST_MARKER = 'v1'\n")

    test_file = tests_dir / "test_preload_py_sample.py"
    test_file.write_text(textwrap.dedent("""
            import os
            import arcticdb

            def test_value():
                assert arcticdb.VALUE == int(os.environ["EXPECTED_VALUE"])
            """))

    sock = _short_sock_path(name="py.sock")
    common = [
        "--socket",
        str(sock),
        "--repo-root",
        str(fake_repo),
        "--no-preload-arcticdb",
        "--preload-arcticdb-py",
    ]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(fake_repo / "python")
    env["EXPECTED_VALUE"] = "1"

    try:
        # 1. Initial run starts preload-py daemon and preloads arcticdb.
        r1 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env)
        assert r1.returncode == 0, r1.stdout + r1.stderr
        assert "1 passed" in r1.stdout
        assert "PytestAssertRewriteWarning" not in r1.stdout + r1.stderr

        st1 = _run_cli(["status", *common], cwd=fake_repo / "python", env=env)
        assert st1.returncode == 0
        info1 = json.loads(st1.stdout)
        assert info1["preload_arcticdb_py"] is True
        assert "arcticdb" in info1["preloaded"]
        assert info1["stale"] is False
        assert info1["runs"] == 1
        pid1 = info1["pid"]

        # 2. Second run without edits reuses the exact same daemon process.
        r2 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env)
        assert r2.returncode == 0, r2.stdout + r2.stderr
        info2 = json.loads(_run_cli(["status", *common], cwd=fake_repo / "python", env=env).stdout)
        assert info2["pid"] == pid1
        assert info2["runs"] == 2

        # 3. Editing python/arcticdb/__init__.py marks daemon stale and transparently recycles it.
        init_py.write_text("VALUE = 42\n")
        future_ns = os.stat(init_py).st_mtime_ns + 2_000_000_000
        os.utime(init_py, ns=(future_ns, future_ns))

        st_stale = json.loads(_run_cli(["status", *common], cwd=fake_repo / "python", env=env).stdout)
        assert st_stale["stale"] is True

        env["EXPECTED_VALUE"] = "42"
        r3 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env)
        assert r3.returncode == 0, r3.stdout + r3.stderr
        assert "1 passed" in r3.stdout

        info3 = json.loads(_run_cli(["status", *common], cwd=fake_repo / "python", env=env).stdout)
        assert info3["pid"] != pid1
        assert info3["stale"] is False
        assert info3["runs"] == 1
        pid2 = info3["pid"]

        # 4. Editing python/tests/conftest.py also triggers automatic recycle.
        conftest_py.write_text("CONFTEST_MARKER = 'v2-updated'\n")
        future_cf_ns = os.stat(conftest_py).st_mtime_ns + 2_000_000_000
        os.utime(conftest_py, ns=(future_cf_ns, future_cf_ns))

        st_cf_stale = json.loads(_run_cli(["status", *common], cwd=fake_repo / "python", env=env).stdout)
        assert st_cf_stale["stale"] is True

        r4 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env)
        assert r4.returncode == 0, r4.stdout + r4.stderr
        info4 = json.loads(_run_cli(["status", *common], cwd=fake_repo / "python", env=env).stdout)
        assert info4["pid"] != pid2
        assert info4["stale"] is False
    finally:
        _run_cli(["stop", *common], cwd=fake_repo / "python", env=env)
        _cleanup_sock_files(sock)


def test_warm_pytest_preload_py_fork_safety_rejects_background_threads(tmp_path):
    # Direct unit check on _verify_fork_safe with an active Python thread.
    started = threading.Event()
    release = threading.Event()

    def _worker():
        started.set()
        release.wait(timeout=5.0)

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    assert started.wait(timeout=5.0)
    try:
        with pytest.raises(RuntimeError, match="active Python threads"):
            warm_pytest_mod._verify_fork_safe(["pytest", "arcticdb"])
    finally:
        release.set()
        t.join(timeout=5.0)

    # End-to-end check: a preloaded arcticdb module spawning a thread refuses to start the forkserver.
    fake_repo = tmp_path / "threaded_repo"
    adb_pkg = fake_repo / "python" / "arcticdb"
    adb_pkg.mkdir(parents=True)
    (adb_pkg / "__init__.py").write_text(textwrap.dedent("""
            import threading, time
            _t = threading.Thread(target=lambda: time.sleep(30), daemon=True)
            _t.start()
            """))
    test_file = tmp_path / "test_noop.py"
    test_file.write_text("def test_noop():\n    assert True\n")

    sock = _short_sock_path(name="unsafe.sock")
    common = [
        "--socket",
        str(sock),
        "--repo-root",
        str(fake_repo),
        "--no-preload-arcticdb",
        "--preload-arcticdb-py",
    ]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(fake_repo / "python")
    try:
        res = _run_cli(["run", *common, "-q", str(test_file)], cwd=tmp_path, env=env)
        assert res.returncode != 0
        assert "Refusing to fork" in res.stderr
    finally:
        _run_cli(["stop", *common], cwd=tmp_path, env=env)
        _cleanup_sock_files(sock)


def test_warm_pytest_preload_py_reapplies_client_arcticdb_env_vars(tmp_path):
    fake_repo = tmp_path / "env_repo"
    adb_pkg = fake_repo / "python" / "arcticdb"
    tests_dir = fake_repo / "python" / "tests"
    adb_pkg.mkdir(parents=True)
    tests_dir.mkdir(parents=True)

    (adb_pkg / "tools.py").write_text(textwrap.dedent("""
            APPLIED = {}

            def set_config_from_env_vars(env_vars):
                for k, v in env_vars.items():
                    if k.startswith("ARCTICDB_"):
                        APPLIED[k] = v
            """))
    (adb_pkg / "__init__.py").write_text(textwrap.dedent("""
            import os
            from arcticdb.tools import set_config_from_env_vars

            set_config_from_env_vars(os.environ)
            """))
    test_file = tests_dir / "test_env_reapply.py"
    test_file.write_text(textwrap.dedent("""
            import os
            from arcticdb import tools

            def test_env_applied_without_daemon_leak():
                if "ARCTICDB_DAEMON_LEAK" not in os.environ:
                    assert "ARCTICDB_DAEMON_LEAK" not in tools.APPLIED
                expected = os.environ.get("EXPECTED_CFG")
                if expected is None:
                    assert "ARCTICDB_CLIENT_CFG" not in tools.APPLIED
                else:
                    assert tools.APPLIED.get("ARCTICDB_CLIENT_CFG") == expected
            """))

    sock = _short_sock_path(name="env.sock")
    common = [
        "--socket",
        str(sock),
        "--repo-root",
        str(fake_repo),
        "--no-preload-arcticdb",
        "--preload-arcticdb-py",
    ]
    base_env = os.environ.copy()
    base_env["PYTHONPATH"] = str(fake_repo / "python")
    try:
        # Start daemon with ARCTICDB_DAEMON_LEAK present; must not leak into subsequent client runs.
        env1 = dict(base_env)
        env1["ARCTICDB_DAEMON_LEAK"] = "should_not_leak"
        env1["ARCTICDB_CLIENT_CFG"] = "run1"
        env1["EXPECTED_CFG"] = "run1"
        r1 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env1)
        assert r1.returncode == 0, r1.stdout + r1.stderr

        # Second run omits ARCTICDB_DAEMON_LEAK and changes ARCTICDB_CLIENT_CFG.
        env2 = dict(base_env)
        env2["ARCTICDB_CLIENT_CFG"] = "run2"
        env2["EXPECTED_CFG"] = "run2"
        r2 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=env2)
        assert r2.returncode == 0, r2.stdout + r2.stderr

        # Third run omits ARCTICDB_CLIENT_CFG completely; preloaded daemon must remain clean.
        r3 = _run_cli(["run", *common, "-q", str(test_file)], cwd=fake_repo / "python", env=base_env)
        assert r3.returncode == 0, r3.stdout + r3.stderr
    finally:
        _run_cli(["stop", *common], cwd=fake_repo / "python", env=base_env)
        _cleanup_sock_files(sock)


def test_warm_pytest_preload_arcticdb_py_runs_real_lmdb_test(tmp_path):
    info = _assert_real_lmdb_preload_mode(sock_name="adbpy.sock", preload_arcticdb_py=True)
    assert info["preload_arcticdb_py"] is True
    assert "arcticdb_ext" in info["preloaded"]
    assert "arcticdb" in info["preloaded"]
    assert "pytest" in info["preloaded"]
    assert info["stale"] is False
