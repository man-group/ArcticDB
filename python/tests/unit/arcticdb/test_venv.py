"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import shutil
import sys
import venv as stdlib_venv
from pathlib import Path
from unittest import mock

import pytest

import arcticdb.util.venv as venv_mod
from arcticdb.util.venv import (
    CompatLibrary,
    ErrorInVenv,
    Venv,
    VenvArctic,
    get_os_specific_venv_python,
)


def _clear_pip_env(monkeypatch):
    for var in venv_mod._PIP_UV_BYPASS_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    for var in ("XDG_CONFIG_HOME", "XDG_CONFIG_DIRS", "APPDATA", "PROGRAMDATA"):
        monkeypatch.delenv(var, raising=False)


def test_init_venv_uses_uv_when_eligible_and_falls_back_to_pip(tmp_path, monkeypatch):
    _clear_pip_env(monkeypatch)
    monkeypatch.setattr(venv_mod, "_custom_pip_config_paths", lambda: [])

    req = tmp_path / "requirements.txt"
    req.write_text("pytest\n", encoding="utf-8")
    venv_dir = tmp_path / "my_venv"

    # Case 1: uv available on PATH and no PIP_* override env vars or pip config files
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

    # Case 3: uv raises ErrorInVenv on uv pip install (after uv venv succeeded) -> falls back to pip
    uv_calls.clear()
    pip_calls.clear()
    pip_venv_create.reset_mock()
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/bin/uv" if name == "uv" else None)

    def _uv_fails_on_install(cmd, cwd=None):
        uv_calls.append((cmd, cwd))
        if cmd[1:3] == ["pip", "install"]:
            raise ErrorInVenv("uv pip install failed")

    monkeypatch.setattr(venv_mod, "_run_process", _uv_fails_on_install)

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    assert len(uv_calls) == 2
    pip_venv_create.assert_called_once_with(venv_dir, with_pip=True, clear=True)
    assert pip_calls == [expected_pip_call]

    # Case 4: uv raises OSError (broken shim) -> falls back to pip and disables uv on retries
    uv_calls.clear()
    pip_calls.clear()
    pip_venv_create.reset_mock()
    monkeypatch.setattr("time.sleep", lambda _: None)
    pip_attempts = 0

    def _uv_oserror(cmd, cwd=None):
        uv_calls.append((cmd, cwd))
        raise OSError("permission denied")

    def _pip_flaky_once(cmd, cwd=None):
        nonlocal pip_attempts
        pip_attempts += 1
        if pip_attempts == 1:
            raise ErrorInVenv("transient pip failure")
        pip_calls.append((cmd, cwd))

    monkeypatch.setattr(venv_mod, "_run_process", _uv_oserror)
    monkeypatch.setattr(venv_mod, "run_shell_command", _pip_flaky_once)

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    assert len(uv_calls) == 1
    assert pip_attempts == 2
    assert pip_venv_create.call_count == 2
    assert pip_calls == [expected_pip_call]


def _assert_init_venv_skips_uv(tmp_path, monkeypatch):
    req = tmp_path / "requirements.txt"
    req.write_text("pytest\n", encoding="utf-8")
    venv_dir = tmp_path / "my_venv"

    uv_calls = []
    pip_calls = []
    pip_venv_create = mock.MagicMock()
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/bin/uv" if name == "uv" else None)
    monkeypatch.setattr(venv_mod, "_run_process", lambda cmd, cwd=None: uv_calls.append((cmd, cwd)))
    monkeypatch.setattr(stdlib_venv, "create", pip_venv_create)
    monkeypatch.setattr(venv_mod, "run_shell_command", lambda cmd, cwd=None: pip_calls.append((cmd, cwd)))

    Venv(venv_dir, str(req), "7.0.0").init_venv()
    assert uv_calls == []
    pip_venv_create.assert_called_once_with(venv_dir, with_pip=True, clear=True)
    assert pip_calls == [
        ([get_os_specific_venv_python(), "-m", "pip", "install", "-r", os.path.abspath(req)], venv_dir)
    ]


@pytest.mark.parametrize("env_var", venv_mod._PIP_UV_BYPASS_ENV_VARS)
def test_init_venv_skips_uv_when_pip_env_override_set(tmp_path, monkeypatch, env_var):
    _clear_pip_env(monkeypatch)
    monkeypatch.setattr(venv_mod, "_custom_pip_config_paths", lambda: [])
    monkeypatch.setenv(env_var, "custom-value")
    _assert_init_venv_skips_uv(tmp_path, monkeypatch)


@pytest.mark.parametrize(
    "rel_path,use_appdata,use_xdg",
    [
        (".config/pip/pip.conf", False, False),
        (".pip/pip.conf", False, False),
        ("xdg/pip/pip.conf", False, True),
        ("appdata/pip/pip.ini", True, False),
    ],
)
def test_init_venv_skips_uv_when_pip_config_file_exists(tmp_path, monkeypatch, rel_path, use_appdata, use_xdg):
    _clear_pip_env(monkeypatch)
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))
    monkeypatch.setattr(venv_mod, "is_running_on_windows", lambda: use_appdata)

    if use_xdg:
        monkeypatch.setenv("XDG_CONFIG_HOME", str(fake_home / "xdg"))
    if use_appdata:
        monkeypatch.setenv("APPDATA", str(fake_home / "appdata"))

    config_file = fake_home / rel_path
    config_file.parent.mkdir(parents=True, exist_ok=True)
    config_file.write_text("[global]\nindex-url = https://internal.mirror/simple\n", encoding="utf-8")
    _assert_init_venv_skips_uv(tmp_path, monkeypatch)


def test_custom_pip_config_paths_includes_system_and_prefix_configs(monkeypatch):
    _clear_pip_env(monkeypatch)
    monkeypatch.setattr(venv_mod, "is_running_on_windows", lambda: False)
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setenv("XDG_CONFIG_DIRS", f"/xdg1{os.pathsep}/xdg2")
    unix_paths = venv_mod._custom_pip_config_paths()
    assert Path("/etc/pip.conf") in unix_paths
    assert Path("/xdg1/pip/pip.conf") in unix_paths
    assert Path("/xdg2/pip/pip.conf") in unix_paths
    assert Path("/Library/Application Support/pip/pip.conf") in unix_paths
    assert Path(sys.prefix) / "pip.conf" in unix_paths

    monkeypatch.setattr(venv_mod, "is_running_on_windows", lambda: True)
    monkeypatch.setenv("PROGRAMDATA", "/fake/programdata")
    win_paths = venv_mod._custom_pip_config_paths()
    assert Path("/fake/programdata") / "pip" / "pip.ini" in win_paths
    assert Path(sys.prefix) / "pip.ini" in win_paths


def test_compat_library_keeps_init_storage_and_cleans_up_arctic_handles(monkeypatch):
    assert hasattr(VenvArctic, "init_storage")
    executed_scripts = []

    class _RecordingVenv:
        def execute_python_file(self, python_path):
            executed_scripts.append(Path(python_path).read_text(encoding="utf-8"))

        def create_arctic(self, uri):
            return VenvArctic(self, uri)

    records = []
    fail_on_create = False
    fail_on_delete = False

    class _StubArctic:
        def __init__(self, uri):
            self.record = {"uri": uri, "created": [], "deleted": [], "released": False}
            records.append(self.record)

        def create_library(self, name):
            if fail_on_create:
                raise RuntimeError("boom on create")
            self.record["created"].append(name)

        def delete_library(self, name):
            if fail_on_delete:
                raise RuntimeError("boom on delete")
            self.record["deleted"].append(name)

        def __del__(self):
            self.record["released"] = True

    monkeypatch.setattr(venv_mod, "Arctic", _StubArctic)

    rec_venv = _RecordingVenv()
    with CompatLibrary(rec_venv, "lmdb:///tmp/fake", ["lib_a", "lib_b"], create_with_current_version=False) as compat:
        # One init_storage() call + one batched create_library call.
        assert len(executed_scripts) == 2
        assert "ac.create_library('lib_a')" in executed_scripts[1]
        assert "ac.create_library('lib_b')" in executed_scripts[1]
        assert set(compat.old_libs.keys()) == {"lib_a", "lib_b"}
    assert records[-1]["deleted"] == ["lib_a", "lib_b"]
    assert records[-1]["released"]

    executed_scripts.clear()
    with CompatLibrary(rec_venv, "lmdb:///tmp/fake", "lib_c", create_with_current_version=True):
        # Only VenvArctic.init_storage() ran in the venv during __enter__.
        assert len(executed_scripts) == 1
    assert records[-2]["created"] == ["lib_c"]
    assert records[-2]["released"]
    assert records[-1]["deleted"] == ["lib_c"]
    assert records[-1]["released"]

    # Exception in create_library still releases the Arctic handle in finally.
    fail_on_create = True
    with pytest.raises(RuntimeError, match="boom on create"):
        with CompatLibrary(rec_venv, "lmdb:///tmp/fake", "lib_d", create_with_current_version=True):
            pass
    assert records[-1]["released"]

    # Exception in delete_library still releases the Arctic handle in finally.
    fail_on_create = False
    fail_on_delete = True
    with pytest.raises(RuntimeError, match="boom on delete"):
        with CompatLibrary(rec_venv, "lmdb:///tmp/fake", "lib_e", create_with_current_version=True):
            pass
    assert records[-1]["released"]
