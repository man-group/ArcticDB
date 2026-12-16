"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import stat
import sys

import pytest

from arcticdb.util.venv import ErrorInVenv, Venv, VenvArctic, is_running_on_windows

pytestmark = pytest.mark.skipif(is_running_on_windows(), reason="The fake venv uses a shell script as its python")


@pytest.fixture
def venv_arctic(tmp_path):
    venv_path = tmp_path / "venv"
    (venv_path / "bin").mkdir(parents=True)
    python = venv_path / "bin" / "python"
    python.write_text(f'#!/bin/sh\nexec {sys.executable} "$@"\n')
    python.chmod(python.stat().st_mode | stat.S_IEXEC)
    return VenvArctic(Venv(venv_path, None, "current"), f"lmdb://{tmp_path / 'lmdb'}")


def test_execute_skips_interpreter_finalization(venv_arctic):
    venv_arctic.execute(["import atexit, os", "atexit.register(os._exit, 3)"])


def test_execute_raises_on_failing_command(venv_arctic):
    with pytest.raises(ErrorInVenv):
        venv_arctic.execute(["raise ValueError()"])
