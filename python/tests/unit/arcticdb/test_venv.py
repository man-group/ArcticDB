"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import errno
import gc
import json
import os
import shutil
import subprocess
import sys
import venv as stdlib_venv
from pathlib import Path
from unittest import mock

import pytest

import arcticdb.util.venv as venv_mod
from arcticdb.util._venv_worker import PersistentVenvWorker
from arcticdb.util.venv import (
    CompatLibrary,
    ErrorInVenv,
    Venv,
    VenvArctic,
    get_os_specific_venv_python,
)


def _create_empty_venv(base_dir: Path, name: str = "test_venv") -> Venv:
    req = base_dir / f"{name}_req.txt"
    req.write_text("", encoding="utf-8")
    v = Venv(base_dir / name, str(req), "test")
    v.init_venv()
    return v


@pytest.fixture(scope="module")
def shared_empty_venv(tmp_path_factory):
    v = _create_empty_venv(tmp_path_factory.mktemp("shared_empty_venv"))
    try:
        yield v
    finally:
        v.tear_down_venv()


def test_venv_persistent_worker_reuses_process_and_isolates_state(shared_empty_venv, tmp_path):
    v = shared_empty_venv
    script_dir_1 = tmp_path / "run1"
    script_dir_1.mkdir()
    (script_dir_1 / "ephemeral_helper.py").write_text("VALUE = 'from-run-1'\n", encoding="utf-8")
    script_1 = script_dir_1 / "s1.py"
    script_1.write_text(
        "\n".join(
            [
                "import json, os, sys",
                "from pathlib import Path",
                "import ephemeral_helper",
                "assert ephemeral_helper.VALUE == 'from-run-1'",
                f"assert Path(os.getcwd()).resolve() == Path({str(v.path)!r}).resolve()",
                f"assert Path(sys.path[0]).resolve() == Path({str(script_dir_1)!r}).resolve()",
                f"assert Path(sys.path[1]).resolve() == Path({str(v.path)!r}).resolve()",
                "LEAKED_GLOBAL = 12345",
                "os.environ['WORKER_MUTATION_LEAK'] = 'should_not_persist'",
                "os.environ['PYTHONPATH'] = 'mutated-pythonpath'",
                "os.chdir(os.path.dirname(__file__))",
                "json._worker_reuse_marker = 'alive'",
                "print(json.dumps({'pid': os.getpid()}))",
                "sys.stderr.write('err-line-1\\n')",
            ]
        ),
        encoding="utf-8",
    )

    res_1 = v.execute_python_file(script_1)
    assert b"err-line-1" in res_1.stderr
    pid_1 = json.loads(res_1.stdout.decode("utf-8"))["pid"]

    script_dir_2 = tmp_path / "run2"
    script_dir_2.mkdir()
    script_2 = script_dir_2 / "s2.py"
    script_2.write_text(
        "\n".join(
            [
                "import json, os, sys",
                "from pathlib import Path",
                "assert 'LEAKED_GLOBAL' not in globals()",
                "assert 'WORKER_MUTATION_LEAK' not in os.environ",
                f"assert Path(os.environ['PYTHONPATH']).resolve() == Path({str(v.path)!r}).resolve()",
                "assert 'ephemeral_helper' not in sys.modules",
                f"assert Path(os.getcwd()).resolve() == Path({str(v.path)!r}).resolve()",
                f"assert Path(sys.path[0]).resolve() == Path({str(script_dir_2)!r}).resolve()",
                f"assert Path(sys.path[1]).resolve() == Path({str(v.path)!r}).resolve()",
                "assert getattr(json, '_worker_reuse_marker', None) == 'alive'",
                "del json._worker_reuse_marker",
                "print(json.dumps({'pid': os.getpid()}))",
            ]
        ),
        encoding="utf-8",
    )

    res_2 = v.execute_python_file(script_2)
    pid_2 = json.loads(res_2.stdout.decode("utf-8"))["pid"]
    assert pid_2 == pid_1


def test_venv_persistent_worker_isolates_stdin(shared_empty_venv, tmp_path):
    v = shared_empty_venv
    script_1 = tmp_path / "stdin_read_and_reassign.py"
    script_1.write_text(
        "\n".join(
            [
                "import io, os, sys",
                "assert sys.stdin.read() == ''",
                "assert os.read(0, 16) == b''",
                "sys.stdin = io.StringIO('script-local-stdin')",
                "assert sys.stdin.read() == 'script-local-stdin'",
                "print(os.getpid())",
            ]
        ),
        encoding="utf-8",
    )
    pid_1 = int(v.execute_python_file(script_1).stdout.decode("utf-8").strip())

    script_2 = tmp_path / "stdin_still_eof.py"
    script_2.write_text(
        "\n".join(
            [
                "import os, sys",
                "assert sys.stdin.read() == ''",
                "assert os.read(0, 16) == b''",
                "print(os.getpid())",
            ]
        ),
        encoding="utf-8",
    )
    pid_2 = int(v.execute_python_file(script_2).stdout.decode("utf-8").strip())
    assert pid_2 == pid_1


def test_venv_persistent_worker_propagates_exceptions_and_exit_codes(shared_empty_venv, tmp_path):
    v = shared_empty_venv
    pid_script = tmp_path / "pid.py"
    pid_script.write_text("import os; print(os.getpid())", encoding="utf-8")
    pid_before = int(v.execute_python_file(pid_script).stdout.decode("utf-8").strip())

    err_script = tmp_path / "fail.py"
    err_script.write_text("print('before-error')\nraise ValueError('specific-boom')\n", encoding="utf-8")
    with pytest.raises(ErrorInVenv, match=r"return code 1") as exc_info:
        v.execute_python_file(err_script)
    msg = str(exc_info.value)
    assert "before-error" in msg
    assert "ValueError: specific-boom" in msg
    assert "Traceback" in msg

    exit_zero = tmp_path / "exit0.py"
    exit_zero.write_text("import sys; sys.exit(0)", encoding="utf-8")
    assert v.execute_python_file(exit_zero).returncode == 0

    exit_code = tmp_path / "exit7.py"
    exit_code.write_text("import sys; sys.exit(7)", encoding="utf-8")
    with pytest.raises(ErrorInVenv, match=r"return code 7"):
        v.execute_python_file(exit_code)

    exit_msg = tmp_path / "exit_msg.py"
    exit_msg.write_text("import sys; sys.exit('custom-exit-text')", encoding="utf-8")
    with pytest.raises(ErrorInVenv, match=r"custom-exit-text"):
        v.execute_python_file(exit_msg)

    # Worker must remain healthy and reuse the same process after handled failures.
    pid_after = int(v.execute_python_file(pid_script).stdout.decode("utf-8").strip())
    assert pid_after == pid_before


def test_venv_persistent_worker_recovers_after_hard_crash(shared_empty_venv, tmp_path):
    v = shared_empty_venv
    pid_script = tmp_path / "pid.py"
    pid_script.write_text("import os; print(os.getpid())", encoding="utf-8")
    pid_before = int(v.execute_python_file(pid_script).stdout.decode("utf-8").strip())

    crash_script = tmp_path / "crash.py"
    crash_script.write_text(
        "import os, sys\nprint('before-hard-crash', flush=True)\nos._exit(42)\n",
        encoding="utf-8",
    )
    with pytest.raises(ErrorInVenv, match=r"return code 42") as exc_info:
        v.execute_python_file(crash_script)
    assert "before-hard-crash" in str(exc_info.value)

    # Next execution automatically respawns a fresh worker process.
    pid_after = int(v.execute_python_file(pid_script).stdout.decode("utf-8").strip())
    assert pid_after != pid_before


def test_venv_parent_env_change_refreshes_worker(shared_empty_venv, tmp_path, monkeypatch):
    v = shared_empty_venv
    check_script = tmp_path / "check_env.py"
    check_script.write_text(
        "\n".join(
            [
                "import json, os",
                "print(json.dumps({'pid': os.getpid(), 'val': os.environ.get('CUSTOM_VENV_VAR', '')}))",
            ]
        ),
        encoding="utf-8",
    )

    initial_info = json.loads(v.execute_python_file(check_script).stdout.decode("utf-8"))
    assert initial_info["val"] == ""

    # Parent os.environ mutation triggers automatic worker refresh so scripts never see stale env.
    monkeypatch.setenv("CUSTOM_VENV_VAR", "from-parent-env")
    refreshed_info = json.loads(v.execute_python_file(check_script).stdout.decode("utf-8"))
    assert refreshed_info["pid"] != initial_info["pid"]
    assert refreshed_info["val"] == "from-parent-env"


def test_venv_persistent_worker_captures_raw_fds_flushes_stdout_and_pickles_main_classes(shared_empty_venv, tmp_path):
    v = shared_empty_venv
    script_1 = tmp_path / "fd_and_pickle.py"
    script_1.write_text(
        "\n".join(
            [
                "import os, pickle, sys, types",
                "os.write(1, b'raw-c-stdout\\n')",
                "os.write(2, b'raw-c-stderr\\n')",
                "class _BufferedStdout:",
                "    def __init__(self, target):",
                "        self._target = target",
                "        self._buf = []",
                "    def write(self, data):",
                "        self._buf.append(data)",
                "        return len(data)",
                "    def flush(self):",
                "        if self._buf:",
                "            self._target.write(''.join(self._buf))",
                "            self._target.flush()",
                "            self._buf.clear()",
                "sys.stdout = _BufferedStdout(sys.stdout)",
                "sys.stdout.write('flushed-before-restore\\n')",
                "class MainDefined:",
                "    def __init__(self, x): self.x = x",
                "roundtrip = pickle.loads(pickle.dumps(MainDefined(7)))",
                "assert roundtrip.x == 7",
                # Register a fake _custom_normalizers module to verify the worker clears it between calls.
                "cleared = []",
                "fake_mod = types.ModuleType('arcticdb.version_store._custom_normalizers')",
                "fake_mod.cleared = cleared",
                "fake_mod.clear_registered_normalizers = lambda c=cleared: c.append(True)",
                "sys.modules['arcticdb.version_store._custom_normalizers'] = fake_mod",
            ]
        ),
        encoding="utf-8",
    )
    res_1 = v.execute_python_file(script_1)
    assert b"raw-c-stdout" in res_1.stdout
    assert b"flushed-before-restore" in res_1.stdout
    assert b"raw-c-stderr" in res_1.stderr

    # Next call on the same worker must succeed (protocol pipe uncorrupted) and observe normalizers cleared.
    script_2 = tmp_path / "verify_reset.py"
    script_2.write_text(
        "\n".join(
            [
                "import sys",
                "fake_mod = sys.modules.pop('arcticdb.version_store._custom_normalizers')",
                "assert fake_mod.cleared == [True]",
                "print('protocol-ok')",
            ]
        ),
        encoding="utf-8",
    )
    res_2 = v.execute_python_file(script_2)
    assert res_2.stdout.decode("utf-8").strip() == "protocol-ok"


@pytest.mark.parametrize(
    "case",
    [
        pytest.param((lambda: "not-json\n", json.JSONDecodeError), id="malformed-json"),
        pytest.param((lambda: (_ for _ in ()).throw(KeyboardInterrupt()), KeyboardInterrupt), id="keyboard-interrupt"),
    ],
)
def test_venv_persistent_worker_closes_on_bad_response_or_interrupt(shared_empty_venv, tmp_path, monkeypatch, case):
    bad_readline, expected_exc = case
    v = shared_empty_venv
    script = tmp_path / "ok.py"
    script.write_text("print('ok')", encoding="utf-8")
    v.execute_python_file(script)

    worker = v._worker
    assert worker is not None
    proc = worker._proc
    assert proc is not None
    monkeypatch.setattr(proc.stdout, "readline", bad_readline)

    with pytest.raises(expected_exc):
        v.execute_python_file(script)

    assert worker._proc is None
    assert proc.poll() is not None
    # Subsequent execution respawns a healthy worker cleanly.
    assert v.execute_python_file(script).stdout.decode("utf-8").strip() == "ok"


@pytest.mark.parametrize(
    "pipe_error",
    [BrokenPipeError("broken pipe"), OSError(errno.EINVAL, "Invalid argument")],
)
def test_venv_dead_pipe_retries_once_and_wraps_repeated_failure(tmp_path, monkeypatch, pipe_error):
    v = Venv(tmp_path / "fake_venv", str(tmp_path / "req.txt"), "test")
    script = tmp_path / "run.py"
    script.write_text("print('ok')", encoding="utf-8")

    created_workers = []
    fail_attempts = 1

    class _StubPipeWorker:
        def __init__(self, *_args):
            self.closed = False
            created_workers.append(self)

        def is_alive(self):
            return not self.closed

        def matches_env(self, _env):
            return True

        def execute(self, script_path):
            if len(created_workers) <= fail_attempts:
                raise pipe_error
            return subprocess.CompletedProcess([sys.executable, script_path], 0, b"recovered\n", b"")

        def close(self):
            self.closed = True

    monkeypatch.setattr(venv_mod, "PersistentVenvWorker", _StubPipeWorker)

    # Case 1: first attempt raises dead-pipe error, second attempt succeeds on respawned worker.
    res = v.execute_python_file(script)
    assert res.stdout == b"recovered\n"
    assert len(created_workers) == 2
    assert created_workers[0].closed
    v.close()

    # Case 2: both attempts raise dead-pipe error -> wrapped in ErrorInVenv, worker reset.
    created_workers.clear()
    fail_attempts = 2
    with pytest.raises(ErrorInVenv, match="Persistent venv worker pipe failed"):
        v.execute_python_file(script)
    assert len(created_workers) == 2
    assert v._worker is None


@pytest.mark.parametrize("bad_handshake", ["not-json\n", "true\n", '{"ready": false}\n'])
def test_worker_verify_handshake_rejects_invalid_and_cleans_up_proc(bad_handshake):
    proc = subprocess.Popen(
        [
            sys.executable,
            "-u",
            "-c",
            f"import sys, time; sys.stdout.write({bad_handshake!r}); sys.stdout.flush(); time.sleep(60)",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    )
    with pytest.raises(ErrorInVenv):
        PersistentVenvWorker._verify_handshake(proc, ErrorInVenv)
    assert proc.poll() is not None


def test_venv_finalizer_stops_worker_on_gc(shared_empty_venv, tmp_path):
    v = Venv(shared_empty_venv.path, shared_empty_venv.requirements_file, "test")
    script = tmp_path / "noop.py"
    script.write_text("print('ok')", encoding="utf-8")
    v.execute_python_file(script)
    proc = v._worker._proc
    assert proc.poll() is None

    del v
    gc.collect()
    assert proc.poll() is not None


def test_venv_tear_down_stops_worker_and_removes_dir(tmp_path):
    v = _create_empty_venv(tmp_path, "disposable_venv")
    script = tmp_path / "noop.py"
    script.write_text("print('ok')", encoding="utf-8")
    v.execute_python_file(script)
    proc = v._worker._proc
    assert proc.poll() is None

    v.tear_down_venv()
    assert proc.poll() is not None
    assert not v.path.exists()


def test_venv_init_prefers_uv_and_falls_back_to_pip(tmp_path, monkeypatch):
    for var in venv_mod._PIP_UV_BYPASS_ENV_VARS:
        monkeypatch.delenv(var, raising=False)

    req = tmp_path / "requirements.txt"
    req.write_text("pytest\n", encoding="utf-8")
    venv_dir = tmp_path / "my_venv"

    # Case 1: uv available on PATH and no PIP_* override env vars
    uv_calls = []
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(venv_mod, "_run_process", lambda cmd, cwd=None: uv_calls.append((cmd, cwd)))
    pip_venv_create = mock.MagicMock()
    monkeypatch.setattr(stdlib_venv, "create", pip_venv_create)

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    pip_venv_create.assert_not_called()
    assert len(uv_calls) == 2
    assert uv_calls[0][0] == ["/fake/bin/uv", "venv", "--clear", "--python", sys.executable, os.path.abspath(venv_dir)]
    assert uv_calls[1][0] == [
        "/fake/bin/uv",
        "pip",
        "install",
        "--python",
        os.path.join(os.path.abspath(venv_dir), get_os_specific_venv_python()),
        "-r",
        os.path.abspath(req),
    ]

    # Case 2: uv absent -> transparent fallback to stdlib venv + pip
    pip_calls = []
    monkeypatch.setattr(shutil, "which", lambda name: None)
    monkeypatch.setattr(venv_mod, "run_shell_command", lambda cmd, cwd=None: pip_calls.append((cmd, cwd)))

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    pip_venv_create.assert_called_once_with(venv_dir, with_pip=True, clear=True)
    expected_pip_call = ([get_os_specific_venv_python(), "-m", "pip", "install", "-r", os.path.abspath(req)], venv_dir)
    assert pip_calls == [expected_pip_call]

    # Case 3: PIP_INDEX_URL set -> bypasses uv even when uv is on PATH
    uv_calls.clear()
    pip_calls.clear()
    pip_venv_create.reset_mock()
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/bin/uv" if name == "uv" else None)
    monkeypatch.setenv("PIP_INDEX_URL", "https://internal.mirror/simple")

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    assert uv_calls == []
    pip_venv_create.assert_called_once_with(venv_dir, with_pip=True, clear=True)
    assert pip_calls == [expected_pip_call]

    # Case 4: uv raises ErrorInVenv -> falls back cleanly to stdlib venv + pip
    monkeypatch.delenv("PIP_INDEX_URL", raising=False)
    pip_calls.clear()
    pip_venv_create.reset_mock()

    def _uv_fails(cmd, cwd=None):
        raise ErrorInVenv("uv pip install failed")

    monkeypatch.setattr(venv_mod, "_run_process", _uv_fails)

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    pip_venv_create.assert_called_once_with(venv_dir, with_pip=True, clear=True)
    assert pip_calls == [expected_pip_call]


def test_compat_library_eliminates_redundant_init_storage_calls(monkeypatch):
    assert not hasattr(VenvArctic, "init_storage")
    executed_scripts = []

    class _RecordingVenv:
        def execute_python_file(self, python_path):
            executed_scripts.append(Path(python_path).read_text(encoding="utf-8"))

        def create_arctic(self, uri):
            return VenvArctic(self, uri)

    fake_arctic_instances = []

    class _StubArctic:
        def __init__(self, uri):
            self.uri = uri
            self.created = []
            self.deleted = []
            fake_arctic_instances.append(self)

        def create_library(self, name):
            self.created.append(name)

        def delete_library(self, name):
            self.deleted.append(name)

    monkeypatch.setattr(venv_mod, "Arctic", _StubArctic)

    # VenvArctic construction itself must NOT execute any no-op init_storage subprocess.
    rec_venv = _RecordingVenv()
    _ = rec_venv.create_arctic("lmdb:///tmp/fake")
    assert executed_scripts == []

    # CompatLibrary(create_with_current_version=False) runs exactly one execute() to create all libraries.
    with CompatLibrary(rec_venv, "lmdb:///tmp/fake", ["lib_a", "lib_b"], create_with_current_version=False) as compat:
        assert len(executed_scripts) == 1
        assert "ac.create_library('lib_a')" in executed_scripts[0]
        assert "ac.create_library('lib_b')" in executed_scripts[0]
        assert set(compat.old_libs.keys()) == {"lib_a", "lib_b"}
    assert fake_arctic_instances[-1].deleted == ["lib_a", "lib_b"]

    # CompatLibrary(create_with_current_version=True) runs zero venv executions during __enter__.
    executed_scripts.clear()
    with CompatLibrary(rec_venv, "lmdb:///tmp/fake", "lib_c", create_with_current_version=True):
        assert executed_scripts == []
    assert fake_arctic_instances[-2].created == ["lib_c"]
    assert fake_arctic_instances[-1].deleted == ["lib_c"]
