"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import contextlib
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from unittest import mock

import pytest
import requests
from requests.structures import CaseInsensitiveDict

import arcticdb.storage_fixtures.azure as azure_mod
import arcticdb.storage_fixtures.mongo as mongo_mod
import arcticdb.storage_fixtures.utils as utils_mod
from arcticdb.storage_fixtures.azure import AzureContainer, AzuriteStorageFixtureFactory
from arcticdb.storage_fixtures.mongo import ManagedMongoDBServer
from arcticdb.storage_fixtures.utils import (
    GracefulProcessUtils,
    ProcessStartOptions,
    ephemeral_port_lock,
    exclusive_file_lock,
    get_ephemeral_port,
)
from tests.conftest import _yield_ephemeral_azurite_container
from tests.util.stress_heavy_lock import STRESS_HEAVY, serialise_stress_heavy_tests

_MINI_HTTP_SERVER_SCRIPT = (
    "import http.server, socketserver, sys\n"
    "body = (sys.argv[2] if len(sys.argv) > 2 else 'ok').encode()\n"
    "class S(socketserver.TCPServer):\n"
    "    allow_reuse_address = True\n"
    "class H(http.server.BaseHTTPRequestHandler):\n"
    "    def do_GET(self):\n"
    "        self.send_response(200)\n"
    "        self.send_header('Content-Length', str(len(body)))\n"
    "        self.end_headers()\n"
    "        self.wfile.write(body)\n"
    "    def log_message(self, *a): pass\n"
    "S(('127.0.0.1', int(sys.argv[1])), H).serve_forever()\n"
)


def _hold_lock_in_child(lock_path: str, events_path: str, hold_sec: float, conn) -> None:
    try:
        with ephemeral_port_lock(lock_path):
            with open(events_path, "a", encoding="utf-8") as f:
                f.write("child-acquired\n")
            conn.send("locked")
            time.sleep(hold_sec)
            with open(events_path, "a", encoding="utf-8") as f:
                f.write("child-releasing\n")
    finally:
        conn.close()


def _build_fail_then_serve_cmd(seen_ports: list):
    def build_cmd(port: int):
        seen_ports.append(port)
        if len(seen_ports) == 1:
            return [sys.executable, "-c", "import sys; sys.exit(1)"]
        return [sys.executable, "-c", _MINI_HTTP_SERVER_SCRIPT, str(port)]

    return build_cmd


def _assert_mini_server_ok(port: int) -> None:
    resp = requests.get(f"http://127.0.0.1:{port}", timeout=5)
    assert resp.status_code == 200
    assert resp.content == b"ok"


def _patch_first_tcp_collision(monkeypatch):
    launched_cmds = []
    terminated = []
    http_kwargs = []
    attempts = 0

    def fake_start(cmd, **kwargs):
        launched_cmds.append(list(cmd))
        proc = mock.MagicMock()
        proc.poll.return_value = None
        return proc

    def fake_wait_tcp(host, port, service, process, **kwargs):
        nonlocal attempts
        attempts += 1
        assert host == "127.0.0.1"
        if attempts == 1:
            raise AssertionError("simulated port collision")

    monkeypatch.setattr(GracefulProcessUtils, "start", staticmethod(fake_start))
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(terminated.append))
    monkeypatch.setattr(utils_mod, "wait_for_tcp_port", fake_wait_tcp)
    monkeypatch.setattr(utils_mod, "wait_for_server_to_come_up", lambda *a, **kw: http_kwargs.append(kw))
    return launched_cmds, terminated, http_kwargs


def test_get_ephemeral_port_is_fast_and_bindable():
    t0 = time.monotonic()
    port = get_ephemeral_port()
    elapsed = time.monotonic() - t0

    assert elapsed < 1.0, f"get_ephemeral_port() took {elapsed:.2f}s"
    assert isinstance(port, int)
    assert 1 <= port <= 65535

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", port))

    other_port = get_ephemeral_port(exclude={port})
    assert other_port != port


def test_get_ephemeral_port_accepts_legacy_positional_seed():
    port = get_ephemeral_port(42)
    assert isinstance(port, int)
    assert 1 <= port <= 65535
    assert get_ephemeral_port(42, exclude={port}) != port


def test_exclusive_file_lock_serializes_aliased_paths(tmp_path):
    lock_path = tmp_path / "nested" / "dir" / "a.lock"
    alias_path = tmp_path / "nested" / "dir" / ".." / "dir" / "a.lock"

    events = []
    first_entered = threading.Event()
    second_errors = []

    def second_thread():
        first_entered.wait(timeout=5)
        try:
            with exclusive_file_lock(alias_path):
                events.append("second-enter")
        except BaseException as exc:
            second_errors.append(exc)

    t = threading.Thread(target=second_thread)
    t.start()
    with exclusive_file_lock(lock_path):
        assert lock_path.exists()
        events.append("first-enter")
        first_entered.set()
        time.sleep(0.15)
        events.append("first-exit")
    t.join(timeout=5)
    assert not t.is_alive()
    assert not second_errors
    assert events == ["first-enter", "first-exit", "second-enter"]


def test_exclusive_file_lock_allows_distinct_paths_concurrently(tmp_path):
    lock_path = tmp_path / "a.lock"
    other_path = tmp_path / "b.lock"

    barrier = threading.Barrier(2, timeout=5)
    other_errors = []

    def hold_other():
        try:
            with exclusive_file_lock(other_path):
                barrier.wait()
        except BaseException as exc:
            other_errors.append(exc)

    t = threading.Thread(target=hold_other)
    t.start()
    with exclusive_file_lock(lock_path):
        barrier.wait()
    t.join(timeout=5)
    assert not t.is_alive()
    assert not other_errors


def test_ephemeral_port_lock_serializes_across_processes(tmp_path):
    lock_path = str(tmp_path / "port.lock")
    events_path = tmp_path / "events.log"
    hold_sec = 0.35
    ctx = multiprocessing.get_context("spawn")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    child = ctx.Process(target=_hold_lock_in_child, args=(lock_path, str(events_path), hold_sec, child_conn))
    child.start()
    child_conn.close()
    try:
        assert parent_conn.poll(timeout=30), "Child process did not acquire lock in time"
        assert parent_conn.recv() == "locked"

        wait_start = time.monotonic()
        with ephemeral_port_lock(lock_path):
            waited = time.monotonic() - wait_start
            with open(events_path, "a", encoding="utf-8") as f:
                f.write("parent-acquired\n")

        assert waited >= hold_sec * 0.6
        assert events_path.read_text(encoding="utf-8").splitlines() == [
            "child-acquired",
            "child-releasing",
            "parent-acquired",
        ]
    finally:
        parent_conn.close()
        child.join(timeout=10)
        if child.is_alive():
            child.kill()
            child.join(timeout=5)


def test_stress_heavy_lock_uses_exclusive_file_lock(monkeypatch, tmp_path):
    worker_basetemp = tmp_path / "session" / "popen-gw0"
    worker_basetemp.mkdir(parents=True)
    expected_lock = tmp_path / "session" / f"{STRESS_HEAVY}.lock"

    tmp_factory = mock.MagicMock()
    tmp_factory.getbasetemp.return_value = worker_basetemp

    req = mock.MagicMock()
    req.node.get_closest_marker.return_value = mock.MagicMock(args=(STRESS_HEAVY,), kwargs={})

    # Without PYTEST_XDIST_WORKER, fixture yields without creating the lock file
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    gen = serialise_stress_heavy_tests.__wrapped__(req, tmp_factory)
    next(gen)
    assert not expected_lock.exists()
    with pytest.raises(StopIteration):
        next(gen)

    # Under xdist with stress_heavy marker, acquires exclusive_file_lock on the shared parent lock file
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw0")
    gen = serialise_stress_heavy_tests.__wrapped__(req, tmp_factory)
    next(gen)
    assert expected_lock.exists()
    with pytest.raises(StopIteration):
        next(gen)


def test_start_on_port_with_retry_allocates_fresh_port_after_failure():
    seen_ports = []
    proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=_build_fail_then_serve_cmd(seen_ports),
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="test-http",
        options=ProcessStartOptions(num_retries=2, timeout=15),
    )
    try:
        assert len(seen_ports) == 2
        assert seen_ports[0] != seen_ports[1]
        assert bound_port == seen_ports[1]
        _assert_mini_server_ok(bound_port)
    finally:
        GracefulProcessUtils.terminate(proc)


def test_start_on_port_with_retry_preserves_explicit_port_across_retries():
    with ephemeral_port_lock():
        explicit_port = get_ephemeral_port()
        seen_ports = []
        proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=_build_fail_then_serve_cmd(seen_ports),
            build_url=lambda port: f"http://127.0.0.1:{port}",
            service_name="test-http",
            options=ProcessStartOptions(port=explicit_port, num_retries=2, timeout=15),
        )
    try:
        assert seen_ports == [explicit_port, explicit_port]
        assert bound_port == explicit_port
        _assert_mini_server_ok(explicit_port)
    finally:
        GracefulProcessUtils.terminate(proc)


def test_start_on_port_with_retry_raises_after_exhausting_retries():
    seen_ports = []

    def build_cmd(port: int):
        seen_ports.append(port)
        return [sys.executable, "-c", "import sys; sys.exit(1)"]

    with pytest.raises(AssertionError, match="died shortly after start up"):
        GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=build_cmd,
            build_url=lambda port: f"http://127.0.0.1:{port}",
            service_name="failing-service",
            options=ProcessStartOptions(num_retries=2, timeout=10),
        )
    assert len(seen_ports) == 2
    assert len(set(seen_ports)) == 2


def test_start_on_port_with_retry_deadline_starts_after_lock_and_bounds_http_wait(monkeypatch):
    clock = [100.0]
    tcp_timeouts = []
    http_timeouts = []

    @contextlib.contextmanager
    def slow_lock():
        # Simulate waiting 5s for another worker to release ephemeral_port_lock()
        clock[0] += 5.0
        yield

    def fake_start(cmd, **kwargs):
        proc = mock.MagicMock()
        proc.poll.return_value = None
        return proc

    def fake_wait_tcp(host, port, service, process, *, timeout, **kwargs):
        tcp_timeouts.append(timeout)
        clock[0] += 3.0

    def fake_wait_http(url, service, process, *, timeout, **kwargs):
        http_timeouts.append(timeout)

    monkeypatch.setattr(utils_mod.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(utils_mod, "ephemeral_port_lock", slow_lock)
    monkeypatch.setattr(utils_mod, "get_ephemeral_port", lambda *, exclude=(): 43210)
    monkeypatch.setattr(GracefulProcessUtils, "start", staticmethod(fake_start))
    monkeypatch.setattr(utils_mod, "wait_for_tcp_port", fake_wait_tcp)
    monkeypatch.setattr(utils_mod, "wait_for_server_to_come_up", fake_wait_http)

    _, bound_port = GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=lambda port: ["fake-server", str(port)],
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="fake-server",
        options=ProcessStartOptions(num_retries=1, timeout=10),
    )
    assert bound_port == 43210
    assert tcp_timeouts == [10.0]
    assert http_timeouts == [7.0]

    # When overall timeout exceeds _TCP_BIND_TIMEOUT_SEC, the lock-held TCP wait stays capped.
    tcp_timeouts.clear()
    http_timeouts.clear()
    GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=lambda port: ["fake-server", str(port)],
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="fake-server",
        options=ProcessStartOptions(num_retries=1, timeout=240),
    )
    assert tcp_timeouts == [utils_mod._TCP_BIND_TIMEOUT_SEC]
    assert http_timeouts == [237.0]


def test_start_with_retry_legacy_static_url_and_cmd(monkeypatch):
    with ephemeral_port_lock():
        port = get_ephemeral_port()
        proc = GracefulProcessUtils.start_with_retry(
            url=f"http://127.0.0.1:{port}",
            service_name="legacy-http",
            num_retries=2,
            timeout=15,
            process_start_cmd=[sys.executable, "-c", _MINI_HTTP_SERVER_SCRIPT, str(port)],
        )
    try:
        _assert_mini_server_ok(port)
    finally:
        GracefulProcessUtils.terminate(proc)

    real_start = GracefulProcessUtils.start
    attempts = 0

    def counting_start(cmd, **kwargs):
        nonlocal attempts
        attempts += 1
        return real_start(cmd, **kwargs)

    monkeypatch.setattr(GracefulProcessUtils, "start", staticmethod(counting_start))
    # Hold a bound, non-listening socket so no concurrent worker can claim the port during the failure check.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as unused:
        unused.bind(("127.0.0.1", 0))
        unused_port = unused.getsockname()[1]
        with pytest.raises(AssertionError, match="died shortly after start up"):
            GracefulProcessUtils.start_with_retry(
                url=f"http://127.0.0.1:{unused_port}",
                service_name="legacy-failing",
                num_retries=2,
                timeout=10,
                process_start_cmd=[sys.executable, "-c", "import sys; sys.exit(1)"],
            )
    assert attempts == 2


def test_azurite_factory_explicit_port_and_fresh_port_on_retry(monkeypatch, tmp_path):
    explicit = AzuriteStorageFixtureFactory(
        port=12345, working_dir=str(tmp_path / "explicit"), use_ssl=False, ssl_test_support=False
    )
    assert explicit.port == 12345
    assert explicit.endpoint_root == "http://127.0.0.1:12345"

    launched_cmds, terminated, http_kwargs = _patch_first_tcp_collision(monkeypatch)
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/azurite" if name == "azurite" else None)
    monkeypatch.setattr(azure_mod, "get_config_int", lambda _k: None)
    monkeypatch.setattr(azure_mod, "set_config_int", lambda _k, _v: None)
    monkeypatch.setattr(azure_mod, "unset_config_int", lambda _k: None)

    def fail_unexpected_is_azurite(self, url, timeout=60):
        raise AssertionError("plain HTTP Azurite startup should not repeat is_azurite() GET")

    monkeypatch.setattr(AzuriteStorageFixtureFactory, "is_azurite", fail_unexpected_is_azurite)

    dynamic_dir = tmp_path / "dynamic"
    dynamic_dir.mkdir()
    with AzuriteStorageFixtureFactory(working_dir=str(dynamic_dir), use_ssl=False, ssl_test_support=False) as factory:
        assert len(launched_cmds) == 2
        port_1 = int(launched_cmds[0][launched_cmds[0].index("--blobPort") + 1])
        port_2 = int(launched_cmds[1][launched_cmds[1].index("--blobPort") + 1])
        assert port_1 != port_2
        assert factory.port == port_2
        assert factory.endpoint_root == f"http://127.0.0.1:{port_2}"
        assert http_kwargs == [
            {"timeout": mock.ANY, "response_check": AzuriteStorageFixtureFactory._is_azurite_response}
        ]
        assert len(terminated) == 1

    assert len(terminated) == 2


def test_mongo_server_explicit_port_and_fresh_port_on_retry(monkeypatch, tmp_path):
    explicit = ManagedMongoDBServer(data_dir=str(tmp_path / "explicit"), port=27018)
    assert explicit._port == 27018
    assert explicit.mongo_uri == "mongodb://127.0.0.1:27018"

    launched_cmds, terminated, http_kwargs = _patch_first_tcp_collision(monkeypatch)
    monkeypatch.setattr(mongo_mod, "get_mongo_client", lambda uri, **kwargs: mock.MagicMock())

    dynamic_dir = tmp_path / "dynamic"
    dynamic_dir.mkdir()
    with ManagedMongoDBServer(data_dir=str(dynamic_dir)) as server:
        assert len(launched_cmds) == 2
        port_1 = int(launched_cmds[0][launched_cmds[0].index("--port") + 1])
        port_2 = int(launched_cmds[1][launched_cmds[1].index("--port") + 1])
        assert port_1 != port_2
        assert server._port == port_2
        assert server.mongo_uri == f"mongodb://127.0.0.1:{port_2}"
        assert http_kwargs == [{"timeout": mock.ANY, "response_check": mongo_mod._is_mongo_http_response}]
        assert len(terminated) == 1

    assert len(terminated) == 2


def _patch_retry_hooks(monkeypatch, *, ports, procs, on_terminate, wait_tcp, wait_http):
    port_iter = iter(ports)
    proc_iter = iter(procs)
    monkeypatch.setattr(utils_mod, "get_ephemeral_port", lambda *, exclude=(): next(port_iter))
    monkeypatch.setattr(GracefulProcessUtils, "start", staticmethod(lambda _cmd, **_kw: next(proc_iter)))
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(on_terminate))
    monkeypatch.setattr(utils_mod, "wait_for_tcp_port", wait_tcp)
    monkeypatch.setattr(utils_mod, "wait_for_server_to_come_up", wait_http)


def test_start_on_port_with_retry_terminates_inside_lock_on_tcp_failure(monkeypatch):
    events = []

    @contextlib.contextmanager
    def tracking_lock():
        events.append("lock_enter")
        try:
            yield
        finally:
            events.append("lock_exit")

    proc_1, proc_2 = mock.MagicMock(), mock.MagicMock()
    tcp_calls = 0

    def fake_wait_tcp(*_a, **_kw):
        nonlocal tcp_calls
        tcp_calls += 1
        if tcp_calls == 1:
            raise AssertionError("tcp bind timed out")

    monkeypatch.setattr(utils_mod, "ephemeral_port_lock", tracking_lock)
    _patch_retry_hooks(
        monkeypatch,
        ports=[41001, 41002],
        procs=[proc_1, proc_2],
        on_terminate=lambda p: events.append(("terminate", p)),
        wait_tcp=fake_wait_tcp,
        wait_http=lambda *_a, **_kw: None,
    )

    proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=lambda port: ["fake", str(port)],
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="fake",
        options=ProcessStartOptions(num_retries=2, timeout=10),
    )
    assert proc is proc_2
    assert bound_port == 41002
    assert tcp_calls == 2
    assert events == ["lock_enter", ("terminate", proc_1), "lock_exit", "lock_enter", "lock_exit"]


def test_start_on_port_with_retry_terminates_on_http_failure(monkeypatch):
    terminated = []
    procs = [mock.MagicMock(), mock.MagicMock()]
    http_calls = 0

    def fake_wait_http(*_a, **_kw):
        nonlocal http_calls
        http_calls += 1
        if http_calls == 1:
            raise AssertionError("http readiness failed")

    _patch_retry_hooks(
        monkeypatch,
        ports=[42001, 42002],
        procs=procs,
        on_terminate=terminated.append,
        wait_tcp=lambda *_a, **_kw: None,
        wait_http=fake_wait_http,
    )

    proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=lambda port: ["fake", str(port)],
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="fake",
        options=ProcessStartOptions(num_retries=2, timeout=10),
    )
    assert proc is procs[1]
    assert bound_port == 42002
    assert http_calls == 2
    assert terminated == [procs[0]]


def test_terminate_windows_ctrl_break_guard(monkeypatch):
    kill_calls = []

    def fake_kill(pid, sig):
        kill_calls.append((pid, sig))
        if pid == 222:
            raise OSError("already exited")

    monkeypatch.setattr(utils_mod, "_WINDOWS", True)
    monkeypatch.setattr(signal, "CTRL_BREAK_EVENT", 1, raising=False)
    monkeypatch.setattr(os, "kill", fake_kill)
    monkeypatch.setattr(GracefulProcessUtils, "wait", staticmethod(lambda _p, _t: 0))

    # Already-exited Popen must skip both os.kill(CTRL_BREAK_EVENT) and p.terminate().
    dead = mock.MagicMock(spec=subprocess.Popen)
    dead.pid = 111
    dead.poll.return_value = 0
    GracefulProcessUtils.terminate(dead)
    assert kill_calls == []
    dead.terminate.assert_not_called()

    # Running Popen sends CTRL_BREAK_EVENT and suppresses OSError.
    running = mock.MagicMock(spec=subprocess.Popen)
    running.pid = 222
    running.poll.return_value = None
    GracefulProcessUtils.terminate(running)
    assert kill_calls == [(222, 1)]
    running.terminate.assert_called_once()


def test_start_on_port_with_retry_rejects_foreign_listener_and_retries(monkeypatch):
    with contextlib.ExitStack() as stack:
        # Start a real foreign HTTP server returning 200 OK ("ok") that does NOT match our service identity.
        foreign_proc, foreign_port = GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=lambda port: [sys.executable, "-c", _MINI_HTTP_SERVER_SCRIPT, str(port)],
            build_url=lambda port: f"http://127.0.0.1:{port}",
            service_name="foreign-http",
            options=ProcessStartOptions(num_retries=2, timeout=15),
        )
        stack.callback(GracefulProcessUtils.terminate, foreign_proc)

        # Gate socket keeps the colliding child alive until response_check observes and rejects "ok".
        gate = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
        gate.bind(("127.0.0.1", 0))
        gate.listen(1)
        gate.settimeout(10.0)
        gate_port = gate.getsockname()[1]

        real_get_ephemeral_port = utils_mod.get_ephemeral_port
        seen_ports = []
        seen_bodies = []
        released = False

        def fake_get_ephemeral_port(*, exclude=()):
            if not seen_ports:
                return foreign_port
            return real_get_ephemeral_port(exclude=set(exclude) | {foreign_port})

        def build_cmd(port: int):
            seen_ports.append(port)
            if port == foreign_port:
                return [
                    sys.executable,
                    "-c",
                    "import socket, sys; "
                    "s = socket.create_connection(('127.0.0.1', int(sys.argv[1])), timeout=10); "
                    "s.recv(1); s.close(); sys.exit(1)",
                    str(gate_port),
                ]
            return [sys.executable, "-c", _MINI_HTTP_SERVER_SCRIPT, str(port), "me"]

        def response_check(resp: requests.Response) -> bool:
            nonlocal released
            seen_bodies.append(resp.text)
            if resp.text == "ok" and not released:
                released = True
                conn, _ = gate.accept()
                conn.close()
            return resp.status_code == 200 and resp.text == "me"

        monkeypatch.setattr(utils_mod, "get_ephemeral_port", fake_get_ephemeral_port)
        proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
            build_cmd=build_cmd,
            build_url=lambda port: f"http://127.0.0.1:{port}",
            service_name="expected-service",
            options=ProcessStartOptions(num_retries=2, timeout=15, response_check=response_check),
        )
        stack.callback(GracefulProcessUtils.terminate, proc)

        assert len(seen_ports) == 2
        assert seen_ports[0] == foreign_port
        assert bound_port == seen_ports[1] != foreign_port
        assert "ok" in seen_bodies
        assert "me" in seen_bodies
        resp = requests.get(f"http://127.0.0.1:{bound_port}", timeout=5)
        assert resp.status_code == 200
        assert resp.text == "me"


def test_service_identity_response_checks():
    azurite_resp = mock.MagicMock(
        headers=CaseInsensitiveDict({"Server": "Azurite-Blob/3.33.0", "X-Ms-Request-Id": "abc"})
    )
    foreign_resp = mock.MagicMock(status_code=200, headers=CaseInsensitiveDict({"Server": "Werkzeug/3.1"}), text="ok")
    assert AzuriteStorageFixtureFactory._is_azurite_response(azurite_resp) is True
    assert AzuriteStorageFixtureFactory._is_azurite_response(foreign_resp) is False

    mongo_resp = mock.MagicMock(
        status_code=200,
        text="It looks like you are trying to access MongoDB over HTTP on the native driver port.",
    )
    assert mongo_mod._is_mongo_http_response(mongo_resp) is True
    assert mongo_mod._is_mongo_http_response(foreign_resp) is False


def test_azure_container_close_clients_closes_both_and_propagates_error():
    container = object.__new__(AzureContainer)
    admin_client = mock.MagicMock()
    admin_client.close.side_effect = RuntimeError("admin close boom")
    blob_client = mock.MagicMock()
    container._admin_client = admin_client
    container.client = blob_client

    with pytest.raises(RuntimeError, match="admin close boom"):
        container.close_clients()

    admin_client.close.assert_called_once()
    blob_client.close.assert_called_once()
    assert container._admin_client is None
    assert container.client is None

    container.close_clients()
    admin_client.close.assert_called_once()
    blob_client.close.assert_called_once()

    # Aliased _admin_client/client (e.g., partial _safe_enter unwind) must close only once.
    shared_client = mock.MagicMock()
    container._admin_client = shared_client
    container.client = shared_client
    container.close_clients()
    shared_client.close.assert_called_once()
    assert container._admin_client is None
    assert container.client is None


def test_azure_container_exit_closes_admin_client_once():
    # cleanup_container + __exit__ must not close _admin_client twice.
    factory = object.__new__(AzuriteStorageFixtureFactory)
    factory.clean_bucket_on_fixture_exit = True
    container = object.__new__(AzureContainer)
    container.factory = factory
    admin_client = mock.MagicMock()
    blob_client = mock.MagicMock()
    container._admin_client = admin_client
    container.client = blob_client
    container.__exit__(None, None, None)
    admin_client.delete_container.assert_called_once_with(timeout=10)
    admin_client.close.assert_called_once()
    blob_client.close.assert_called_once()
    assert container._admin_client is None
    assert container.client is None


def test_yield_ephemeral_azurite_container_skips_exit_and_closes_clients():
    # _yield_ephemeral_azurite_container skips __exit__/cleanup_container and calls close_clients().
    fake_factory = mock.MagicMock()
    fake_container = mock.MagicMock()
    fake_factory.create_fixture.return_value = fake_container
    gen = _yield_ephemeral_azurite_container(fake_factory)
    assert next(gen) is fake_container
    with pytest.raises(StopIteration):
        next(gen)
    fake_container.__enter__.assert_called_once()
    fake_container.close_clients.assert_called_once()
    fake_container.__exit__.assert_not_called()
