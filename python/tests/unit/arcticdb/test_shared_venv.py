"""
Copyright 2026 Man Group Operations Limited
Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.
As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import concurrent.futures
import multiprocessing
import os
import threading
import time
from pathlib import Path
from typing import List

import pytest

from tests.util.shared_venv import get_or_create_shared_venv, shared_compat_venvs_dir


class _FakeVenv:
    """Lightweight Venv double used to verify shared-venv synchronization without running pip."""

    def __init__(self, venv_path: Path, requirements_file: str, version: str):
        self.path = venv_path
        self.requirements_file = requirements_file
        self.version = version

    def init_venv(self) -> None:
        self.path.mkdir(parents=True, exist_ok=True)
        (self.path / "installed.txt").write_text(f"{self.version}:{self.requirements_file}\n", encoding="utf-8")


class _ProcessRecordingVenv(_FakeVenv):
    """Top-level picklable Venv double for spawned multiprocessing workers."""

    def init_venv(self) -> None:
        time.sleep(0.15)  # Hold lock briefly to force contention across workers.
        super().init_venv()
        with (self.path.parent / f"{self.version}.builds.log").open("a", encoding="utf-8") as f:
            f.write(f"built:{os.getpid()}\n")


def _spawn_worker_get_shared_venv(base_dir: Path, version: str, ready_barrier, result_queue) -> None:
    try:
        ready_barrier.wait()
        venv_obj = get_or_create_shared_venv(base_dir, version, "req.txt", venv_cls=_ProcessRecordingVenv)
        result_queue.put(("ok", (venv_obj.path, (venv_obj.path / "installed.txt").is_file())))
    except BaseException as exc:
        result_queue.put(("err", f"{type(exc).__name__}: {exc}"))


def _run_spawned_workers(base_dir: Path, version: str, num_workers: int):
    ctx = multiprocessing.get_context("spawn")
    ready_barrier = ctx.Barrier(num_workers)
    result_queue = ctx.Queue()
    procs = [
        ctx.Process(target=_spawn_worker_get_shared_venv, args=(base_dir, version, ready_barrier, result_queue))
        for _ in range(num_workers)
    ]
    for proc in procs:
        proc.start()

    try:
        results = []
        for _ in range(num_workers):
            status, payload = result_queue.get(timeout=30)
            assert status == "ok", f"spawned worker failed: {payload}"
            results.append(payload)
        for proc in procs:
            proc.join(timeout=30)
            assert proc.exitcode == 0
        return results
    finally:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=5)


def test_shared_venv_built_once_across_concurrent_threads(tmp_path):
    build_count = 0
    count_lock = threading.Lock()
    barrier = threading.Barrier(4)

    class _SlowCountingVenv(_FakeVenv):
        def init_venv(self) -> None:
            nonlocal build_count
            with count_lock:
                build_count += 1
            time.sleep(0.1)  # Hold lock briefly to force contention across threads.
            super().init_venv()

    def _worker() -> Path:
        barrier.wait()
        venv_obj = get_or_create_shared_venv(tmp_path / "compat_venvs", "1.6.2", "req.txt", venv_cls=_SlowCountingVenv)
        assert (venv_obj.path / "installed.txt").is_file()
        return venv_obj.path

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_worker) for _ in range(4)]
        paths = [fut.result() for fut in futures]

    assert build_count == 1
    assert len(set(paths)) == 1
    assert paths[0] == (tmp_path / "compat_venvs" / "1.6.2").resolve()
    assert (tmp_path / "compat_venvs" / "1.6.2.ready").is_file()


def test_shared_venv_built_once_across_concurrent_processes(tmp_path):
    base_dir = tmp_path / "compat_venvs"
    num_workers = 3
    results = _run_spawned_workers(base_dir, "7.0.0", num_workers)

    expected_path = (base_dir / "7.0.0").resolve()
    assert results == [(expected_path, True)] * num_workers
    build_lines = (base_dir / "7.0.0.builds.log").read_text(encoding="utf-8").splitlines()
    assert len(build_lines) == 1
    assert (base_dir / "7.0.0.ready").is_file()


def test_shared_venv_cleans_up_on_failure_and_recovers(tmp_path):
    base_dir = tmp_path / "compat_venvs"
    attempts = 0

    class _FlakyVenv(_FakeVenv):
        def init_venv(self) -> None:
            nonlocal attempts
            attempts += 1
            self.path.mkdir(parents=True, exist_ok=True)
            (self.path / "partial.txt").write_text("half-built\n", encoding="utf-8")
            if attempts == 1:
                raise RuntimeError("simulated pip install failure")
            super().init_venv()

    with pytest.raises(RuntimeError, match="simulated pip install failure"):
        get_or_create_shared_venv(base_dir, "5.0.0", "req.txt", venv_cls=_FlakyVenv)

    assert not (base_dir / "5.0.0.ready").exists()
    assert not (base_dir / "5.0.0").exists()

    recovered = get_or_create_shared_venv(base_dir, "5.0.0", "req.txt", venv_cls=_FlakyVenv)
    assert attempts == 2
    assert (base_dir / "5.0.0.ready").is_file()
    assert (recovered.path / "installed.txt").is_file()


def test_shared_venv_wipes_stale_partial_dir_without_ready_marker(tmp_path):
    base_dir = tmp_path / "compat_venvs"
    stale_dir = base_dir / "4.5.1"
    stale_dir.mkdir(parents=True)
    stale_marker = stale_dir / "corrupt_partial_file"
    stale_marker.write_text("from killed builder\n", encoding="utf-8")

    venv_obj = get_or_create_shared_venv(base_dir, "4.5.1", "req.txt", venv_cls=_FakeVenv)
    assert not stale_marker.exists()
    assert (venv_obj.path / "installed.txt").is_file()
    assert (base_dir / "4.5.1.ready").is_file()


def test_shared_venv_deduplicates_same_version_and_isolates_distinct_versions(tmp_path):
    base_dir = tmp_path / "compat_venvs"
    built_versions: List[str] = []

    class _TrackingVenv(_FakeVenv):
        def init_venv(self) -> None:
            built_versions.append(self.version)
            super().init_venv()

    # old_venv("1.6.2") and pandas_v1_venv both request "1.6.2" and share one venv.
    first = get_or_create_shared_venv(base_dir, "1.6.2", "requirements-1.6.2.txt", venv_cls=_TrackingVenv)
    second = get_or_create_shared_venv(base_dir, "1.6.2", "requirements-1.6.2.txt", venv_cls=_TrackingVenv)
    latest = get_or_create_shared_venv(base_dir, "latest", "requirements-latest.txt", venv_cls=_TrackingVenv)

    assert first.path == second.path
    assert first.path != latest.path
    assert built_versions == ["1.6.2", "latest"]


@pytest.mark.parametrize("bad_key", ["", ".", "..", "a/b", "a\\b"])
def test_shared_venv_rejects_unsafe_version_keys(tmp_path, bad_key):
    with pytest.raises(ValueError, match="Invalid shared venv key"):
        get_or_create_shared_venv(tmp_path, bad_key, "req.txt", venv_cls=_FakeVenv)


def test_shared_compat_venvs_dir_uses_parent_under_xdist(tmp_path, monkeypatch):
    worker_basetemp = tmp_path / "session_root" / "popen-gw0"
    worker_basetemp.mkdir(parents=True)

    class _StubTmpPathFactory:
        def getbasetemp(self) -> Path:
            return worker_basetemp

    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")
    assert shared_compat_venvs_dir(_StubTmpPathFactory()) == tmp_path / "session_root" / "compat_venvs"

    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    assert shared_compat_venvs_dir(_StubTmpPathFactory()) == worker_basetemp / "compat_venvs"
