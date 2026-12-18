"""
Copyright 2026 Man Group Operations Limited
Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import shutil
from pathlib import Path
from typing import Callable, TypeVar, Union

from arcticdb.storage_fixtures.utils import exclusive_file_lock

_VenvT = TypeVar("_VenvT")


def shared_compat_venvs_dir(tmp_path_factory) -> Path:
    """Return the session-shared directory for compat venvs across xdist workers."""
    base = tmp_path_factory.getbasetemp()
    # Under pytest-xdist each worker's basetemp is <session basetemp>/popen-gwN; the parent is shared by the session.
    if "PYTEST_XDIST_WORKER" in os.environ:
        base = base.parent
    return base / "compat_venvs"


def get_or_create_shared_venv(
    base_dir: Union[str, os.PathLike],
    version: str,
    requirements_file: Union[str, os.PathLike],
    *,
    venv_cls: Callable[[Path, str, str], _VenvT],
) -> _VenvT:
    """Build a compat venv at most once per session and share it across xdist workers.

    The build is serialised per ``version`` by a cross-process file lock and gated by an atomically
    written ``.ready`` marker. Partial directories left by a failed or killed builder are wiped before
    building so a broken venv is never reused. Callers must not tear down the returned venv during
    worker exit because sibling workers may still be executing against it; pytest's session basetemp
    cleanup removes it at the end of the run.
    """
    if not version or "/" in version or "\\" in version or version in (".", ".."):
        raise ValueError(f"Invalid shared venv key: {version!r}")

    base_path = Path(base_dir)
    base_path.mkdir(parents=True, exist_ok=True)
    # Resolve once so Venv.path matches os.getcwd() inside subprocesses even on macOS (/var -> /private/var).
    base_path = base_path.resolve()
    venv_dir = base_path / version
    lock_file = base_path / f"{version}.lock"
    ready_file = base_path / f"{version}.ready"
    requirements_str = os.fspath(requirements_file)

    with exclusive_file_lock(lock_file):
        venv_obj = venv_cls(venv_dir, requirements_str, version)
        if ready_file.is_file() and venv_dir.is_dir():
            return venv_obj

        ready_file.unlink(missing_ok=True)
        shutil.rmtree(venv_dir, ignore_errors=True)
        tmp_ready = base_path / f".{version}.ready.tmp"
        try:
            venv_obj.init_venv()
            tmp_ready.write_text("ready\n", encoding="utf-8")
            os.replace(tmp_ready, ready_file)
        except BaseException:
            ready_file.unlink(missing_ok=True)
            shutil.rmtree(venv_dir, ignore_errors=True)
            raise
        finally:
            tmp_ready.unlink(missing_ok=True)
        return venv_obj
