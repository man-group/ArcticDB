"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import json
import os
import subprocess
import tempfile
from typing import Dict, Optional

_WORKER_SCRIPT = r"""
import gc
import json
import os
import sys
import traceback
import types

_proto_in_fd = os.dup(0)
os.set_inheritable(_proto_in_fd, False)
_proto_in = os.fdopen(_proto_in_fd, "r", encoding="utf-8")
_proto_out_fd = os.dup(1)
os.set_inheritable(_proto_out_fd, False)
_proto_out = os.fdopen(_proto_out_fd, "w", encoding="utf-8", buffering=1, newline="\n")
_devnull_fd = os.open(os.devnull, os.O_RDWR)
os.set_inheritable(_devnull_fd, False)


def _norm_path(path):
    return os.path.normcase(os.path.realpath(path))


_base_cwd = os.getcwd()
_base_cwd_prefix = os.path.join(_norm_path(_base_cwd), "")
_base_sys_path = list(sys.path)
_tail_sys_path = _base_sys_path[1:] if (_base_sys_path and _base_sys_path[0] == "") else _base_sys_path
_base_argv = list(sys.argv)
_base_env = dict(os.environ)
_orig_stdin = sys.stdin
_orig_stdout = sys.stdout
_orig_stderr = sys.stderr

_proto_out.write(json.dumps({"ready": True}) + "\n")
_proto_out.flush()
os.dup2(_devnull_fd, 0)
os.dup2(_devnull_fd, 1)
os.dup2(_devnull_fd, 2)


def _reset_arctic_state():
    mod = sys.modules.get("arcticdb.version_store._custom_normalizers")
    if mod is not None:
        clear_fn = getattr(mod, "clear_registered_normalizers", None)
        if clear_fn is not None:
            clear_fn()


def _evict_script_dir_modules(script_dir):
    prefix = os.path.join(_norm_path(script_dir), "")
    for name, mod in list(sys.modules.items()):
        mod_file = getattr(mod, "__file__", None)
        if mod_file:
            norm_file = _norm_path(mod_file)
            if norm_file.startswith(prefix) and not norm_file.startswith(_base_cwd_prefix):
                sys.modules.pop(name, None)


def _restore_env():
    for k in list(os.environ):
        if k not in _base_env:
            os.environ.pop(k, None)
    for k, v in _base_env.items():
        if os.environ.get(k) != v:
            os.environ[k] = v


def _run_script(script_path, stdout_path, stderr_path):
    rc = 0
    script_dir = os.path.dirname(script_path)
    out_f = open(stdout_path, "wb")
    err_f = open(stderr_path, "wb")
    orig_main = sys.modules.get("__main__")
    run_main = types.ModuleType("__main__")
    run_main.__file__ = script_path
    try:
        try:
            sys.stdout.flush()
            sys.stderr.flush()
            os.dup2(out_f.fileno(), 1)
            os.dup2(err_f.fileno(), 2)
            os.chdir(_base_cwd)
            sys.path[:] = [script_dir] + _tail_sys_path
            sys.argv[:] = [script_path]
            sys.modules["__main__"] = run_main
            with open(script_path, "r", encoding="utf-8") as src_f:
                source = src_f.read()
            code = compile(source, script_path, "exec")
            exec(code, run_main.__dict__)
        except SystemExit as exc:
            if exc.code is None or exc.code == 0:
                rc = 0
            elif isinstance(exc.code, int):
                rc = int(exc.code)
            else:
                sys.stderr.write(f"{exc.code}\n")
                rc = 1
        except BaseException:
            traceback.print_exc()
            rc = 1
        finally:
            for _stream in (sys.stdout, sys.stderr):
                try:
                    if _stream is not None:
                        _stream.flush()
                except Exception:
                    pass
            sys.stdin = _orig_stdin
            sys.stdout = _orig_stdout
            sys.stderr = _orig_stderr
            if orig_main is not None:
                sys.modules["__main__"] = orig_main
            run_main.__dict__.clear()
            _reset_arctic_state()
            _evict_script_dir_modules(script_dir)
            sys.path[:] = _base_sys_path
            sys.argv[:] = _base_argv
            os.chdir(_base_cwd)
            _restore_env()
            gc.collect()
            for _stream in (_orig_stdout, _orig_stderr):
                try:
                    _stream.flush()
                except Exception:
                    pass
    finally:
        os.dup2(_devnull_fd, 0)
        os.dup2(_devnull_fd, 1)
        os.dup2(_devnull_fd, 2)
        out_f.close()
        err_f.close()
    return rc


while True:
    _line = _proto_in.readline()
    if not _line:
        break
    _line = _line.strip()
    if not _line:
        continue
    _req = json.loads(_line)
    _rc = _run_script(_req["script"], _req["stdout"], _req["stderr"])
    _proto_out.write(json.dumps({"returncode": _rc}) + "\n")
    _proto_out.flush()
"""


def _read_file_bytes(path: str) -> bytes:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError:
        return b""


def _close_proc_pipes(proc: subprocess.Popen) -> None:
    for stream in (proc.stdin, proc.stdout, proc.stderr):
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass


def _abort_proc(proc: subprocess.Popen, *, graceful: bool = False) -> int:
    if proc.poll() is None:
        if graceful:
            try:
                rc = proc.wait(timeout=2)
                _close_proc_pipes(proc)
                return rc
            except subprocess.TimeoutExpired:
                pass
        proc.kill()
    rc = proc.wait()
    _close_proc_pipes(proc)
    return rc


class PersistentVenvWorker:
    """Long-lived Python subprocess inside a Venv that reuses imported modules across execute() calls."""

    def __init__(self, python_executable: str, venv_path: str, env: Dict[str, str], error_cls):
        self._python_executable = python_executable
        self._env = dict(env)
        self._proc: Optional[subprocess.Popen] = None
        self._start(venv_path, error_cls)

    def _start(self, venv_path: str, error_cls) -> None:
        worker_env = dict(self._env)
        worker_env["PYTHONUNBUFFERED"] = "1"
        proc = subprocess.Popen(
            [self._python_executable, "-u", "-c", _WORKER_SCRIPT],
            cwd=venv_path,
            env=worker_env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self._verify_handshake(proc, error_cls)
        self._proc = proc

    @staticmethod
    def _verify_handshake(proc: subprocess.Popen, error_cls) -> None:
        assert proc.stdout is not None and proc.stderr is not None
        try:
            ready_line = proc.stdout.readline()
            if not ready_line:
                stderr_text = proc.stderr.read()
                rc = _abort_proc(proc, graceful=True)
                raise error_cls(f"Persistent venv worker failed to start (returncode={rc})\nstderr:\n{stderr_text}")
            try:
                msg = json.loads(ready_line)
            except json.JSONDecodeError as exc:
                rc = _abort_proc(proc)
                raise error_cls(
                    f"Persistent venv worker sent invalid handshake {ready_line!r} (returncode={rc})"
                ) from exc
            if not (isinstance(msg, dict) and msg.get("ready")):
                rc = _abort_proc(proc)
                raise error_cls(f"Unexpected persistent venv worker handshake: {msg!r} (returncode={rc})")
        except BaseException:
            _abort_proc(proc)
            raise

    def is_alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def matches_env(self, env: Dict[str, str]) -> bool:
        return self._env == env

    def execute(self, script_path: str) -> subprocess.CompletedProcess:
        proc = self._proc
        if proc is None:
            raise RuntimeError("Persistent venv worker is not running")
        assert proc.stdin is not None and proc.stdout is not None
        with tempfile.TemporaryDirectory() as io_dir:
            stdout_path = os.path.join(io_dir, "stdout.bin")
            stderr_path = os.path.join(io_dir, "stderr.bin")
            payload = json.dumps({"script": script_path, "stdout": stdout_path, "stderr": stderr_path}) + "\n"
            try:
                proc.stdin.write(payload)
                proc.stdin.flush()
                response_line = proc.stdout.readline()
                if not response_line:
                    return self._handle_worker_crash(proc, script_path, stdout_path, stderr_path)
                rc = int(json.loads(response_line)["returncode"])
            except BaseException:
                self.close()
                raise
            stdout_bytes = _read_file_bytes(stdout_path)
            stderr_bytes = _read_file_bytes(stderr_path)
        return subprocess.CompletedProcess(
            args=[self._python_executable, script_path],
            returncode=rc,
            stdout=stdout_bytes,
            stderr=stderr_bytes,
        )

    def _handle_worker_crash(
        self, proc: subprocess.Popen, script_path: str, stdout_path: str, stderr_path: str
    ) -> subprocess.CompletedProcess:
        self._proc = None
        try:
            assert proc.stderr is not None
            extra_stderr = proc.stderr.read().encode("utf-8", errors="replace")
            rc = proc.wait()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            _close_proc_pipes(proc)
        stdout_bytes = _read_file_bytes(stdout_path)
        stderr_bytes = _read_file_bytes(stderr_path) + extra_stderr
        return subprocess.CompletedProcess(
            args=[self._python_executable, script_path],
            returncode=rc if rc != 0 else 1,
            stdout=stdout_bytes,
            stderr=stderr_bytes,
        )

    def close(self) -> None:
        proc = self._proc
        self._proc = None
        if proc is None:
            return
        try:
            self._terminate_process(proc)
        finally:
            _close_proc_pipes(proc)

    @staticmethod
    def _terminate_process(proc: subprocess.Popen) -> None:
        if proc.poll() is not None:
            return
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except OSError:
                pass
        try:
            proc.wait(timeout=5)
            return
        except subprocess.TimeoutExpired:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=2)
            return
        except subprocess.TimeoutExpired:
            pass
        proc.kill()
        proc.wait(timeout=2)
