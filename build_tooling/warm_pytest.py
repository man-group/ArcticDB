#!/usr/bin/env python3
"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.

Unix-only warm pytest forkserver daemon for fast local edit-test loops.

Pre-imports immutable heavy 3rd-party packages (pytest, numpy, pandas, pyarrow, etc.)
and optionally the compiled ``arcticdb_ext`` binary BEFORE any C++ threadpools start, then
forks a fresh child process for each test invocation so ``python/arcticdb/*.py`` and
``tests/*.py`` are always freshly imported with zero stale Python code.

Opt-in ``--preload-arcticdb-py`` additionally pre-imports fork-safe ``arcticdb`` Python
modules before ``os.fork()`` and watches ``python/arcticdb/**/*.py``, ``python/arcticc/**/*.py``,
extension binaries, and ``python/tests/conftest.py``, transparently recycling the daemon
whenever any watched file changes.
"""

import argparse
import contextlib
import errno
import hashlib
import importlib
import json
import logging
import os
import random
import select
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    import fcntl
except ImportError:
    fcntl = None

_DEFAULT_IDLE_TIMEOUT_S = 1800.0
_STARTUP_TIMEOUT_S = 30.0
_PRELOAD_THIRD_PARTY = (
    "pytest",
    "numpy",
    "pandas",
    "pyarrow",
    "requests",
    "boto3",
    "moto.server",
    "yaml",
    "packaging",
    "google.protobuf",
    "msgpack",
    "pymongo",
    "azure.core",
)
# Fork-safe ArcticDB Python modules preloaded under opt-in --preload-arcticdb-py.
# Deliberately excludes pytest plugins (hypothesis) and tests.conftest so pytest
# assertion rewriting emits zero PytestAssertRewriteWarning and per-run test env
# flags (ARCTICDB_EXTENDED_MARKS, ARCTICDB_STORAGE_*, etc.) are evaluated fresh.
_PRELOAD_ARCTICDB_PY = (
    "arcticdb",
    "arcticdb.storage_fixtures.api",
    "arcticdb.storage_fixtures.azure",
    "arcticdb.storage_fixtures.file_backed",
    "arcticdb.storage_fixtures.lmdb",
    "arcticdb.storage_fixtures.s3",
    "arcticdb.storage_fixtures.mongo",
    "arcticdb.storage_fixtures.in_memory",
    "arcticdb.storage_fixtures.utils",
    "arcticdb.util.test",
    "arcticdb.util.venv",
    "arcticdb.toolbox.query_stats",
    "arcticdb.version_store._custom_normalizers",
)
_MAX_UNIX_SOCKET_PATH_BYTES = 95
_HDR_STRUCT = struct.Struct("!I")


@dataclass
class _DaemonState:
    repo_root: Path
    sock_path: Path
    idle_timeout: float
    preload_arcticdb: bool
    preload_arcticdb_py: bool
    extra_watch: Tuple[str, ...]
    startup_fingerprint: Dict[str, Dict[str, Any]]
    pytest_mod: Any
    loaded_modules: List[str]
    started_at: float
    server_fd: int
    daemon_lock_fd: int
    wakeup_r: int
    wakeup_w: int
    runs: int = 0
    stop_requested: bool = False


def _supports_forkserver() -> bool:
    return (
        fcntl is not None
        and hasattr(os, "fork")
        and hasattr(os, "getuid")
        and hasattr(socket, "AF_UNIX")
        and hasattr(socket, "send_fds")
        and hasattr(socket, "recv_fds")
    )


def _default_repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    lst = os.lstat(path)
    if not stat.S_ISDIR(lst.st_mode):
        raise PermissionError(f"Runtime path {path} is not a directory")
    if lst.st_uid != os.getuid():
        raise PermissionError(f"Runtime directory {path} is not owned by uid {os.getuid()}")
    os.chmod(path, 0o700)


def _private_runtime_dir() -> Path:
    uid = os.getuid()
    bases = [Path(tempfile.gettempdir())]
    xdg_runtime = os.environ.get("XDG_RUNTIME_DIR")
    if xdg_runtime:
        bases.insert(0, Path(xdg_runtime))
    short_fallback = Path(os.sep, "tmp")
    if short_fallback not in bases:
        bases.append(short_fallback)

    for base in bases:
        candidate = base / f"adb-wp-{uid}"
        sample = candidate / ("s-" + "0" * 16 + ".sock")
        if len(str(sample).encode("utf-8")) <= _MAX_UNIX_SOCKET_PATH_BYTES:
            _ensure_private_dir(candidate)
            return candidate
    fallback = short_fallback / f"adb-wp-{uid}"
    _ensure_private_dir(fallback)
    return fallback


def default_socket_path(
    repo_root: Path,
    python_exe: str,
    preload_arcticdb: bool,
    preload_arcticdb_py: bool = False,
) -> Path:
    key_src = f"{repo_root.resolve()}|{os.path.realpath(python_exe)}|preload={int(preload_arcticdb)}"
    if preload_arcticdb_py:
        key_src += "|preload_py=1"
    digest = hashlib.sha256(key_src.encode("utf-8")).hexdigest()[:16]
    return _private_runtime_dir() / f"s-{digest}.sock"


def _extension_watch_paths(repo_root: Path) -> List[Path]:
    py_dir = repo_root / "python"
    if not py_dir.is_dir():
        return []
    found: List[Path] = []
    for ext_path in sorted(py_dir.glob("arcticdb_ext*.so")):
        found.append(ext_path)
        resolved_dir = ext_path.resolve().parent
        if resolved_dir.is_dir():
            found.extend(sorted(resolved_dir.glob("libarcticdb_*.dylib")))
            found.extend(sorted(resolved_dir.glob("libarcticdb_*.so*")))
    return found


def _python_tree_watch_paths(root: Path) -> List[Path]:
    if not root.is_dir():
        return []
    found: List[Path] = []
    stack = [str(root)]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    name = entry.name
                    if name == "__pycache__" or name.startswith("."):
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                    elif name.endswith((".py", ".so")):
                        found.append(Path(entry.path))
        except OSError:
            continue
    found.sort()
    return found


def discover_watch_paths(
    repo_root: Path,
    preload_arcticdb: bool,
    extra_watch: Sequence[str] = (),
    preload_arcticdb_py: bool = False,
) -> List[Path]:
    paths: List[Path] = [Path(__file__).resolve()]
    if preload_arcticdb or preload_arcticdb_py:
        paths.extend(_extension_watch_paths(repo_root))
    if preload_arcticdb_py:
        py_dir = repo_root / "python"
        paths.extend(_python_tree_watch_paths(py_dir / "arcticdb"))
        paths.extend(_python_tree_watch_paths(py_dir / "arcticc"))
        paths.append(py_dir / "tests" / "conftest.py")
    paths.extend(Path(raw) for raw in extra_watch)
    return list(dict.fromkeys(paths))


def _stat_path(path: Path) -> Dict[str, Any]:
    try:
        lst = os.lstat(path)
    except OSError:
        return {"exists": False}
    info: Dict[str, Any] = {
        "exists": True,
        "l_ino": lst.st_ino,
        "l_mtime_ns": lst.st_mtime_ns,
        "l_size": lst.st_size,
    }
    if stat.S_ISLNK(lst.st_mode):
        try:
            resolved = os.path.realpath(path)
            st = os.stat(resolved)
            info.update({"realpath": resolved, "ino": st.st_ino, "mtime_ns": st.st_mtime_ns, "size": st.st_size})
        except OSError:
            info["target_exists"] = False
    else:
        info.update({"ino": lst.st_ino, "mtime_ns": lst.st_mtime_ns, "size": lst.st_size})
    return info


def compute_watch_fingerprint(
    repo_root: Path,
    preload_arcticdb: bool,
    extra_watch: Sequence[str] = (),
    preload_arcticdb_py: bool = False,
) -> Dict[str, Dict[str, Any]]:
    return {
        str(p): _stat_path(p)
        for p in discover_watch_paths(
            repo_root,
            preload_arcticdb,
            extra_watch,
            preload_arcticdb_py=preload_arcticdb_py,
        )
    }


def _close_fds(fds: Sequence[int]) -> None:
    for fd in fds:
        with contextlib.suppress(OSError):
            os.close(fd)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks: List[bytes] = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise EOFError("Peer closed connection unexpectedly")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _send_json(sock: socket.socket, message: Dict[str, Any], fds: Sequence[int] = ()) -> None:
    payload = json.dumps(message).encode("utf-8")
    header = _HDR_STRUCT.pack(len(payload))
    if fds:
        sent = socket.send_fds(sock, [header], list(fds))
        if sent < len(header):
            sock.sendall(header[sent:])
    else:
        sock.sendall(header)
    sock.sendall(payload)


def _recv_json(sock: socket.socket, max_fds: int = 0) -> Tuple[Dict[str, Any], List[int]]:
    fds: List[int] = []
    try:
        if max_fds > 0:
            header, recv_fds, _flags, _addr = socket.recv_fds(sock, _HDR_STRUCT.size, max_fds)
            fds = list(recv_fds)
            if not header:
                raise EOFError("Peer closed connection before header")
            if len(header) < _HDR_STRUCT.size:
                header += _recv_exact(sock, _HDR_STRUCT.size - len(header))
        else:
            header = _recv_exact(sock, _HDR_STRUCT.size)
        (length,) = _HDR_STRUCT.unpack(header)
        payload = _recv_exact(sock, length)
        return json.loads(payload.decode("utf-8")), fds
    except BaseException:
        _close_fds(fds)
        raise


def _verify_fork_safe(loaded: Sequence[str]) -> None:
    if threading.active_count() != 1:
        raise RuntimeError(
            f"Refusing to fork with {threading.active_count()} active Python threads after preload ({loaded})"
        )
    if "arcticdb_ext" in loaded or "arcticdb_ext" in sys.modules:
        cpp_async = importlib.import_module("arcticdb_ext.cpp_async")
        if cpp_async.is_task_scheduler_initialized():
            raise RuntimeError("Refusing to fork because arcticdb TaskScheduler is already initialized")


@contextlib.contextmanager
def _clean_arcticdb_env_for_preload():
    saved: Dict[str, str] = {}
    for key in list(os.environ):
        upper = key.upper()
        if upper.startswith(("ARCTICDB_", "ARCTIC_NATIVE_")):
            saved[key] = os.environ.pop(key)
    try:
        yield
    finally:
        os.environ.update(saved)


def _preload_modules(
    repo_root: Path,
    preload_arcticdb: bool,
    preload_arcticdb_py: bool = False,
) -> Tuple[Any, List[str]]:
    py_dir = str(repo_root / "python")
    if os.path.isdir(py_dir) and py_dir not in sys.path:
        sys.path.insert(0, py_dir)

    pytest_mod = importlib.import_module("pytest")
    loaded: List[str] = ["pytest"]
    optional_names = list(_PRELOAD_THIRD_PARTY[1:])
    if preload_arcticdb:
        optional_names.append("arcticdb_ext")

    for name in optional_names:
        with contextlib.suppress(ImportError):
            importlib.import_module(name)
            loaded.append(name)

    if preload_arcticdb_py:
        with _clean_arcticdb_env_for_preload():
            for name in _PRELOAD_ARCTICDB_PY:
                with contextlib.suppress(ImportError):
                    importlib.import_module(name)
                    loaded.append(name)

    _verify_fork_safe(loaded)
    return pytest_mod, loaded


def _install_child_stdio(fds: Sequence[int]) -> None:
    stdin_fd, stdout_fd, stderr_fd = fds[0], fds[1], fds[2]
    os.dup2(stdin_fd, 0)
    os.dup2(stdout_fd, 1)
    os.dup2(stderr_fd, 2)
    _close_fds([fd for fd in (stdin_fd, stdout_fd, stderr_fd) if fd > 2])
    with contextlib.suppress(AttributeError, OSError):
        sys.stdout.reconfigure(line_buffering=os.isatty(1))
        sys.stderr.reconfigure(line_buffering=True)


def _reapply_preloaded_env_state() -> None:
    tools_mod = sys.modules.get("arcticdb.tools")
    if tools_mod is not None and hasattr(tools_mod, "set_config_from_env_vars"):
        tools_mod.set_config_from_env_vars(os.environ)

    marks_mod = sys.modules.get("arcticdb.util.marks")
    if marks_mod is not None:
        marks_mod.SHORTER_LOGS = os.getenv("ARCTICDB_SHORTER_LOGS", "0") == "1"
        marks_mod.ARCTICDB_USING_CONDA = os.getenv("ARCTICDB_USING_CONDA", "0") == "1"
        test_mod = sys.modules.get("arcticdb.util.test")
        if test_mod is not None and hasattr(test_mod, "SHORTER_LOGS"):
            test_mod.SHORTER_LOGS = marks_mod.SHORTER_LOGS

    mongo_mod = sys.modules.get("arcticdb.storage_fixtures.mongo")
    if mongo_mod is not None and hasattr(mongo_mod, "logger"):
        mongo_log_level = os.getenv("ARCTICDB_mongo_test_fixture_loglevel")
        if mongo_log_level:
            level_name = mongo_log_level.upper()
            if level_name in {"DEBUG", "INFO", "WARN", "ERROR"}:
                mongo_mod.logger.setLevel(getattr(logging, level_name))


def _configure_child_environment(repo_root: Path, req: Dict[str, Any]) -> List[str]:
    env = req.get("env")
    if isinstance(env, dict):
        os.environ.clear()
        os.environ.update({str(k): str(v) for k, v in env.items()})
    tempfile.tempdir = None
    _reapply_preloaded_env_state()

    py_dir = str(repo_root / "python")
    if os.path.isdir(py_dir) and py_dir not in sys.path:
        sys.path.insert(0, py_dir)

    pythonpath = os.environ.get("PYTHONPATH", "")
    for entry in reversed(pythonpath.split(os.pathsep)):
        if entry and entry not in sys.path:
            sys.path.insert(0, entry)

    cwd = req.get("cwd")
    if cwd:
        os.chdir(cwd)
        if cwd not in sys.path:
            sys.path.insert(0, cwd)

    importlib.invalidate_caches()
    random.seed()
    argv = [str(a) for a in req.get("argv", [])]
    sys.argv = ["pytest", *argv]
    return argv


def _exit_code_from_system_exit(exc: SystemExit) -> int:
    if isinstance(exc.code, int):
        return exc.code
    return 0 if exc.code is None else 1


def _run_pytest_in_child(
    pytest_mod: Any,
    repo_root: Path,
    req: Dict[str, Any],
    fds: Sequence[int],
    close_fds: Sequence[int],
) -> None:
    rc = 1
    try:
        signal.signal(signal.SIGINT, signal.default_int_handler)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        _close_fds(close_fds)
        _install_child_stdio(fds)
        argv = _configure_child_environment(repo_root, req)
        rc = int(pytest_mod.main(argv))
    except SystemExit as exc:
        rc = _exit_code_from_system_exit(exc)
    except KeyboardInterrupt:
        rc = 130
    except BaseException:
        traceback.print_exc(file=sys.stderr)
        rc = 1
    finally:
        with contextlib.suppress(OSError):
            sys.stdout.flush()
            sys.stderr.flush()
        os._exit(rc)


def _drain_fd(fd: int) -> None:
    with contextlib.suppress(OSError):
        os.read(fd, 1024)


def _normalize_wait_exit_code(status: int) -> int:
    rc = os.waitstatus_to_exitcode(status)
    return 128 + (-rc) if rc < 0 else rc


def _wait_for_child_exit(child_pid: int, timeout_s: float) -> Optional[int]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        wpid, status = os.waitpid(child_pid, os.WNOHANG)
        if wpid == child_pid:
            return _normalize_wait_exit_code(status)
        time.sleep(0.02)
    return None


def _cancel_child(child_pid: int) -> Optional[int]:
    with contextlib.suppress(ProcessLookupError):
        os.kill(child_pid, signal.SIGINT)
    exit_code = _wait_for_child_exit(child_pid, 3.0)
    if exit_code is not None:
        return exit_code
    with contextlib.suppress(ProcessLookupError):
        os.kill(child_pid, signal.SIGTERM)
    exit_code = _wait_for_child_exit(child_pid, 5.0)
    if exit_code is not None:
        return exit_code
    with contextlib.suppress(ProcessLookupError):
        os.kill(child_pid, signal.SIGKILL)
    return None


def _client_requested_cancel(conn: socket.socket) -> bool:
    try:
        data = conn.recv(64)
    except OSError:
        return True
    return data == b"" or b"C" in data


def _wait_child_or_cancel(child_pid: int, conn: socket.socket, wakeup_r: int) -> Tuple[int, bool]:
    cancelled = False
    while True:
        wpid, status = os.waitpid(child_pid, os.WNOHANG)
        if wpid == child_pid:
            return _normalize_wait_exit_code(status), cancelled

        rlist = [wakeup_r] if cancelled else [wakeup_r, conn]
        try:
            ready, _, _ = select.select(rlist, [], [], 0.1)
        except InterruptedError:
            continue

        if wakeup_r in ready:
            _drain_fd(wakeup_r)

        if not cancelled and conn in ready and _client_requested_cancel(conn):
            cancelled = True
            exit_code = _cancel_child(child_pid)
            if exit_code is not None:
                return exit_code, True


def _safe_unlink_socket(sock_path: Path, expected_ino: Optional[int]) -> None:
    with contextlib.suppress(OSError):
        st = os.lstat(sock_path)
        if expected_ino is None or st.st_ino == expected_ino:
            sock_path.unlink()


def _bind_unix_socket(sock_path: Path) -> Tuple[socket.socket, int]:
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    with contextlib.suppress(OSError):
        sock_path.unlink()
    old_umask = os.umask(0o077)
    try:
        server.bind(str(sock_path))
        os.chmod(sock_path, 0o600)
    except BaseException:
        server.close()
        raise
    finally:
        os.umask(old_umask)
    bound_ino = os.lstat(sock_path).st_ino
    server.listen(16)
    return server, bound_ino


def _status_payload(state: _DaemonState, is_stale: bool) -> Dict[str, Any]:
    return {
        "ok": True,
        "pid": os.getpid(),
        "uptime_s": round(time.monotonic() - state.started_at, 3),
        "runs": state.runs,
        "preload_arcticdb": state.preload_arcticdb,
        "preload_arcticdb_py": state.preload_arcticdb_py,
        "preloaded": state.loaded_modules,
        "stale": is_stale,
        "socket": str(state.sock_path),
        "idle_timeout": state.idle_timeout,
    }


def _handle_run_request(conn: socket.socket, req: Dict[str, Any], fds: List[int], state: _DaemonState) -> None:
    if len(fds) != 3:
        _send_json(conn, {"ok": False, "error": f"Expected 3 stdio fds, got {len(fds)}"})
        return
    sys.stdout.flush()
    sys.stderr.flush()
    child_pid = os.fork()
    if child_pid == 0:
        _run_pytest_in_child(
            pytest_mod=state.pytest_mod,
            repo_root=state.repo_root,
            req=req,
            fds=fds,
            close_fds=[state.server_fd, state.daemon_lock_fd, conn.fileno(), state.wakeup_r, state.wakeup_w],
        )
    _close_fds(fds)
    fds.clear()
    state.runs += 1
    exit_code, _cancelled = _wait_child_or_cancel(child_pid, conn, state.wakeup_r)
    with contextlib.suppress(OSError):
        _send_json(conn, {"ok": True, "exit_code": exit_code})


def _handle_client_connection(conn: socket.socket, state: _DaemonState) -> None:
    fds: List[int] = []
    try:
        req, fds = _recv_json(conn, max_fds=3)
        cmd = req.get("cmd")
        current_fp = compute_watch_fingerprint(
            state.repo_root,
            state.preload_arcticdb,
            state.extra_watch,
            preload_arcticdb_py=state.preload_arcticdb_py,
        )
        is_stale = current_fp != state.startup_fingerprint

        if cmd == "status":
            _send_json(conn, _status_payload(state, is_stale))
        elif cmd == "stop":
            _send_json(conn, {"ok": True, "pid": os.getpid()})
            state.stop_requested = True
        elif cmd == "run" and is_stale:
            _send_json(conn, {"ok": False, "stale": True})
            state.stop_requested = True
        elif cmd == "run":
            _handle_run_request(conn, req, fds, state)
        else:
            _send_json(conn, {"ok": False, "error": f"Unknown command: {cmd!r}"})
    except EOFError:
        pass
    finally:
        _close_fds(fds)
        conn.close()


def _accept_with_timeout(server: socket.socket, timeout: float) -> Optional[socket.socket]:
    try:
        ready, _, _ = select.select([server], [], [], min(1.0, timeout))
    except InterruptedError:
        return None
    if not ready:
        return None
    try:
        conn, _ = server.accept()
        return conn
    except OSError as exc:
        if exc.errno in (errno.EINTR, errno.EAGAIN):
            return None
        raise


def _daemon_lock_path(sock_path: Path) -> Path:
    return sock_path.with_suffix(".daemon.lock")


def _is_daemon_alive(sock_path: Path) -> bool:
    lock_path = _daemon_lock_path(sock_path)
    if not lock_path.exists():
        return False
    try:
        fd = os.open(str(lock_path), os.O_RDWR)
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def _serve_daemon(
    sock_path: Path,
    repo_root: Path,
    idle_timeout: float,
    preload_arcticdb: bool,
    extra_watch: Sequence[str],
    preload_arcticdb_py: bool = False,
) -> int:
    _ensure_private_dir(sock_path.parent)
    lock_path = _daemon_lock_path(sock_path)
    daemon_lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(daemon_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(daemon_lock_fd)
        return 0

    try:
        startup_fingerprint = compute_watch_fingerprint(
            repo_root,
            preload_arcticdb,
            extra_watch,
            preload_arcticdb_py=preload_arcticdb_py,
        )
        pytest_mod, loaded_modules = _preload_modules(
            repo_root,
            preload_arcticdb,
            preload_arcticdb_py=preload_arcticdb_py,
        )

        wakeup_r, wakeup_w = os.pipe()
        os.set_blocking(wakeup_r, False)
        os.set_blocking(wakeup_w, False)
        server, bound_ino = _bind_unix_socket(sock_path)

        state = _DaemonState(
            repo_root=repo_root,
            sock_path=sock_path,
            idle_timeout=idle_timeout,
            preload_arcticdb=preload_arcticdb,
            preload_arcticdb_py=preload_arcticdb_py,
            extra_watch=tuple(extra_watch),
            startup_fingerprint=startup_fingerprint,
            pytest_mod=pytest_mod,
            loaded_modules=loaded_modules,
            started_at=time.monotonic(),
            server_fd=server.fileno(),
            daemon_lock_fd=daemon_lock_fd,
            wakeup_r=wakeup_r,
            wakeup_w=wakeup_w,
        )

        def _handle_stop_signal(_signum: int, _frame: Any) -> None:
            state.stop_requested = True

        def _handle_sigchld(_signum: int, _frame: Any) -> None:
            with contextlib.suppress(OSError):
                os.write(wakeup_w, b"x")

        signal.signal(signal.SIGTERM, _handle_stop_signal)
        signal.signal(signal.SIGINT, _handle_stop_signal)
        signal.signal(signal.SIGCHLD, _handle_sigchld)

        try:
            last_activity = state.started_at
            while not state.stop_requested:
                remaining = idle_timeout - (time.monotonic() - last_activity)
                if remaining <= 0:
                    break
                conn = _accept_with_timeout(server, remaining)
                if conn is None:
                    continue
                _handle_client_connection(conn, state)
                last_activity = time.monotonic()
        finally:
            server.close()
            _close_fds([wakeup_r, wakeup_w])
            _safe_unlink_socket(sock_path, bound_ino)
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(daemon_lock_fd, fcntl.LOCK_UN)
        os.close(daemon_lock_fd)
    return 0


def _connect_socket(sock_path: Path, timeout: Optional[float] = 5.0) -> Optional[socket.socket]:
    if not sock_path.exists():
        return None
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(timeout)
    try:
        client.connect(str(sock_path))
        return client
    except OSError:
        client.close()
        return None


def _request_status(sock_path: Path) -> Optional[Dict[str, Any]]:
    client = _connect_socket(sock_path, timeout=2.0)
    if client is None:
        return None
    try:
        _send_json(client, {"cmd": "status"})
        resp, _ = _recv_json(client)
        return resp
    except (OSError, EOFError):
        return None
    finally:
        client.close()


def _request_stop(sock_path: Path, wait_timeout: float = 5.0) -> bool:
    client = _connect_socket(sock_path, timeout=2.0)
    if client is None:
        if not _is_daemon_alive(sock_path):
            with contextlib.suppress(OSError):
                sock_path.unlink()
        return False
    try:
        _send_json(client, {"cmd": "stop"})
        _recv_json(client)
    except (OSError, EOFError):
        pass
    finally:
        client.close()

    deadline = time.monotonic() + wait_timeout
    while time.monotonic() < deadline:
        if not _is_daemon_alive(sock_path) and not sock_path.exists():
            return True
        time.sleep(0.02)
    return True


def _spawn_daemon_process(
    sock_path: Path,
    repo_root: Path,
    idle_timeout: float,
    preload_arcticdb: bool,
    extra_watch: Sequence[str],
    preload_arcticdb_py: bool = False,
) -> Tuple[subprocess.Popen, Path]:
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "_serve",
        "--socket",
        str(sock_path),
        "--repo-root",
        str(repo_root),
        "--idle-timeout",
        str(idle_timeout),
        "--preload-arcticdb" if preload_arcticdb else "--no-preload-arcticdb",
        "--preload-arcticdb-py" if preload_arcticdb_py else "--no-preload-arcticdb-py",
    ]
    for w in extra_watch:
        cmd.extend(["--watch", str(w)])

    env = os.environ.copy()
    if sys.platform == "darwin":
        env.setdefault("OBJC_DISABLE_INITIALIZE_FORK_SAFETY", "YES")

    log_path = sock_path.with_suffix(".log")
    with open(log_path, "wb") as log_file, open(os.devnull, "rb") as devnull:
        proc = subprocess.Popen(
            cmd,
            stdin=devnull,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
            close_fds=True,
        )
    return proc, log_path


def _ensure_daemon_started(
    sock_path: Path,
    repo_root: Path,
    idle_timeout: float,
    preload_arcticdb: bool,
    extra_watch: Sequence[str],
    preload_arcticdb_py: bool = False,
) -> None:
    _ensure_private_dir(sock_path.parent)
    lock_path = sock_path.with_suffix(".lock")
    with open(lock_path, "w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        status = _request_status(sock_path)
        if status and status.get("ok"):
            if not status.get("stale"):
                return
            _request_stop(sock_path)
        elif _is_daemon_alive(sock_path):
            # A live daemon owns this socket and is busy running a test; never unlink or duplicate it.
            return

        with contextlib.suppress(OSError):
            sock_path.unlink()

        proc, log_path = _spawn_daemon_process(
            sock_path,
            repo_root,
            idle_timeout,
            preload_arcticdb,
            extra_watch,
            preload_arcticdb_py=preload_arcticdb_py,
        )
        deadline = time.monotonic() + _STARTUP_TIMEOUT_S
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                err_tail = log_path.read_text(errors="replace")[-2000:] if log_path.exists() else ""
                raise RuntimeError(f"Warm pytest daemon exited prematurely (code {proc.returncode}):\n{err_tail}")
            st = _request_status(sock_path)
            if st and st.get("ok"):
                return
            time.sleep(0.02)

        raise TimeoutError(f"Timed out waiting for warm pytest daemon on {sock_path}")


def _send_run_once(client: socket.socket, pytest_args: Sequence[str]) -> Dict[str, Any]:
    prev_sigint = signal.getsignal(signal.SIGINT)

    def _forward_sigint(_signum: int, _frame: Any) -> None:
        with contextlib.suppress(OSError):
            client.sendall(b"C")

    signal.signal(signal.SIGINT, _forward_sigint)
    try:
        sys.stdout.flush()
        sys.stderr.flush()
        req = {
            "cmd": "run",
            "cwd": os.getcwd(),
            "env": dict(os.environ),
            "argv": list(pytest_args),
        }
        _send_json(client, req, fds=(sys.stdin.fileno(), sys.stdout.fileno(), sys.stderr.fileno()))
        resp, _ = _recv_json(client)
        return resp
    finally:
        signal.signal(signal.SIGINT, prev_sigint)


def _wait_daemon_exit(sock_path: Path, timeout_s: float = 3.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and _is_daemon_alive(sock_path):
        time.sleep(0.01)


def _run_via_daemon(
    sock_path: Path,
    repo_root: Path,
    idle_timeout: float,
    preload_arcticdb: bool,
    extra_watch: Sequence[str],
    pytest_args: Sequence[str],
    preload_arcticdb_py: bool = False,
) -> int:
    if not _supports_forkserver():
        return subprocess.call([sys.executable, "-m", "pytest", *pytest_args])

    for attempt in range(2):
        _ensure_daemon_started(
            sock_path,
            repo_root,
            idle_timeout,
            preload_arcticdb,
            extra_watch,
            preload_arcticdb_py=preload_arcticdb_py,
        )
        client = _connect_socket(sock_path, timeout=None)
        if client is None:
            if attempt == 0:
                continue
            raise RuntimeError(f"Could not connect to warm pytest daemon on {sock_path}")

        try:
            resp = _send_run_once(client, pytest_args)
        except (OSError, EOFError):
            if attempt == 0:
                _wait_daemon_exit(sock_path)
                continue
            return 130
        finally:
            client.close()

        if resp.get("stale") and attempt == 0:
            _wait_daemon_exit(sock_path)
            continue
        if not resp.get("ok"):
            sys.stderr.write(f"warm_pytest error: {resp.get('error', resp)}\n")
            return 2
        return int(resp.get("exit_code", 1))

    sys.stderr.write("warm_pytest error: daemon remained stale after restart\n")
    return 2


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--socket", type=Path, default=None, help="Unix domain socket path")
    parser.add_argument("--repo-root", type=Path, default=_default_repo_root(), help="Repository root path")
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=_DEFAULT_IDLE_TIMEOUT_S,
        help="Auto-shutdown daemon after this many idle seconds (default: 1800)",
    )
    parser.add_argument(
        "--preload-arcticdb",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Preload compiled arcticdb_ext in the daemon (default: enabled)",
    )
    parser.add_argument(
        "--preload-arcticdb-py",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Preload fork-safe Python arcticdb modules in the daemon and watch python/arcticdb/**/*.py, "
            "extension binaries, and python/tests/conftest.py for automatic recycle (default: disabled)"
        ),
    )
    parser.add_argument(
        "--watch",
        action="append",
        default=[],
        help="Additional file path to watch for daemon auto-restart (repeatable)",
    )


def _parse_cli(argv: Sequence[str]) -> Tuple[argparse.Namespace, List[str]]:
    parser = argparse.ArgumentParser(
        prog="warm_pytest.py",
        description="Warm pytest forkserver daemon for fast local edit-test loops (macOS/Linux).",
        allow_abbrev=False,
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser(
        "run",
        help="Run pytest via the warm forkserver (starts daemon if needed)",
        allow_abbrev=False,
    )
    _add_common_args(run_p)

    status_p = sub.add_parser("status", help="Show daemon status", allow_abbrev=False)
    _add_common_args(status_p)

    stop_p = sub.add_parser("stop", help="Stop the running daemon", allow_abbrev=False)
    _add_common_args(stop_p)

    serve_p = sub.add_parser("_serve", help=argparse.SUPPRESS, allow_abbrev=False)
    _add_common_args(serve_p)

    if argv and argv[0] == "run":
        ns, extra = parser.parse_known_args(argv)
        if extra and extra[0] == "--":
            extra = extra[1:]
        return ns, extra

    ns = parser.parse_args(argv)
    return ns, []


def main(argv: Optional[Sequence[str]] = None) -> int:
    ns, extra = _parse_cli(list(sys.argv[1:] if argv is None else argv))
    if not _supports_forkserver():
        if ns.command == "run":
            return subprocess.call([sys.executable, "-m", "pytest", *extra])
        sys.stderr.write("warm_pytest.py forkserver is only supported on Unix (macOS/Linux).\n")
        return 1

    repo_root = ns.repo_root.resolve()
    sock_path = (
        ns.socket
        if ns.socket is not None
        else default_socket_path(
            repo_root,
            sys.executable,
            ns.preload_arcticdb,
            preload_arcticdb_py=ns.preload_arcticdb_py,
        )
    )

    if ns.command == "_serve":
        return _serve_daemon(
            sock_path=sock_path,
            repo_root=repo_root,
            idle_timeout=ns.idle_timeout,
            preload_arcticdb=ns.preload_arcticdb,
            extra_watch=ns.watch,
            preload_arcticdb_py=ns.preload_arcticdb_py,
        )

    if ns.command == "status":
        status = _request_status(sock_path)
        if not status:
            print(json.dumps({"running": False, "socket": str(sock_path)}))
            return 1
        print(json.dumps({"running": True, **status}))
        return 0

    if ns.command == "stop":
        stopped = _request_stop(sock_path)
        print(json.dumps({"stopped": stopped, "socket": str(sock_path)}))
        return 0

    if ns.command == "run":
        return _run_via_daemon(
            sock_path=sock_path,
            repo_root=repo_root,
            idle_timeout=ns.idle_timeout,
            preload_arcticdb=ns.preload_arcticdb,
            extra_watch=ns.watch,
            pytest_args=extra,
            preload_arcticdb_py=ns.preload_arcticdb_py,
        )

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
