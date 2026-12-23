"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import contextlib
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from unittest import mock

import pytest
import requests
from requests.structures import CaseInsensitiveDict

import arcticdb.storage_fixtures.azure as azure_mod
import arcticdb.storage_fixtures.mongo as mongo_mod
import arcticdb.storage_fixtures.utils as utils_mod
from arcticdb.storage_fixtures.azure import AzuriteStorageFixtureFactory
from arcticdb.storage_fixtures.mongo import ManagedMongoDBServer
from arcticdb.storage_fixtures.utils import (
    GracefulProcessUtils,
    ProcessStartOptions,
    get_ephemeral_port,
)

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


def _patch_first_http_failure(monkeypatch):
    launched_cmds = []
    launched_procs = []
    terminated = []
    http_kwargs = []
    attempts = 0

    def fake_start(cmd, **kwargs):
        launched_cmds.append(list(cmd))
        proc = mock.MagicMock()
        proc.poll.return_value = None
        launched_procs.append(proc)
        return proc

    def fake_wait_http(*_a, **kw):
        nonlocal attempts
        attempts += 1
        http_kwargs.append(kw)
        if attempts == 1:
            raise AssertionError("simulated port collision")

    monkeypatch.setattr(GracefulProcessUtils, "start", staticmethod(fake_start))
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(terminated.append))
    monkeypatch.setattr(utils_mod, "wait_for_server_to_come_up", fake_wait_http)
    return launched_cmds, launched_procs, terminated, http_kwargs


def test_get_ephemeral_port_is_fast_bindable_and_advances():
    t0 = time.monotonic()
    port_1 = get_ephemeral_port()
    elapsed = time.monotonic() - t0

    assert elapsed < 1.0, f"get_ephemeral_port() took {elapsed:.2f}s"
    assert isinstance(port_1, int)
    assert (
        utils_mod._PORT_POOL_START
        <= port_1
        < utils_mod._PORT_POOL_START + utils_mod._PORT_SLICE_COUNT * utils_mod._PORT_SLICE_SIZE
    )

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", port_1))

    # Consecutive calls in the same process advance the cursor and skip excluded ports.
    port_2 = get_ephemeral_port()
    assert port_2 != port_1
    assert get_ephemeral_port(exclude={port_1, port_2}) not in {port_1, port_2}


def test_get_ephemeral_port_accepts_legacy_positional_seed():
    port = get_ephemeral_port(42)
    assert isinstance(port, int)
    assert 1 <= port <= 65535
    assert get_ephemeral_port(42, exclude={port}) != port


def test_get_ephemeral_port_assigns_disjoint_slices_per_xdist_worker(monkeypatch):
    monkeypatch.setattr(utils_mod, "_PORT_SLICE_CURSORS", {})
    worker_ranges = {}
    for worker_idx in (0, 1, 2, 74):
        monkeypatch.setenv("PYTEST_XDIST_WORKER", f"gw{worker_idx}")
        expected_start = utils_mod._PORT_POOL_START + worker_idx * utils_mod._PORT_SLICE_SIZE
        expected_end = expected_start + utils_mod._PORT_SLICE_SIZE
        ports = {get_ephemeral_port() for _ in range(5)}
        assert len(ports) == 5
        assert all(expected_start <= p < expected_end for p in ports)
        worker_ranges[worker_idx] = ports

    all_ports = [p for ports in worker_ranges.values() for p in ports]
    assert len(all_ports) == len(set(all_ports))


def test_get_ephemeral_port_skips_occupied_and_falls_back_to_os_port_zero(monkeypatch):
    monkeypatch.setattr(utils_mod, "_PORT_SLICE_CURSORS", {})
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw3")
    slice_start = utils_mod._PORT_POOL_START + 3 * utils_mod._PORT_SLICE_SIZE
    slice_ports = set(range(slice_start, slice_start + utils_mod._PORT_SLICE_SIZE))

    # Force cursor to start at a port currently bound by another socket; allocator must skip it.
    occupied_port = get_ephemeral_port()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as busy:
        busy.bind(("127.0.0.1", occupied_port))
        busy.listen(1)
        utils_mod._PORT_SLICE_CURSORS[(os.getpid(), 3)] = occupied_port - slice_start
        next_port = get_ephemeral_port()
        assert next_port != occupied_port
        assert next_port in slice_ports

    # Excluding the entire worker slice falls back cleanly to OS port-0 allocation.
    fallback_port = get_ephemeral_port(exclude=slice_ports)
    assert fallback_port not in slice_ports
    assert 1 <= fallback_port <= 65535
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", fallback_port))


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


def test_start_on_port_with_retry_terminates_on_http_failure(monkeypatch):
    _, launched_procs, terminated, http_kwargs = _patch_first_http_failure(monkeypatch)
    port_iter = iter([14001, 14002])
    monkeypatch.setattr(utils_mod, "get_ephemeral_port", lambda *, exclude=(): next(port_iter))

    proc, bound_port = GracefulProcessUtils.start_on_port_with_retry(
        build_cmd=lambda port: ["fake", str(port)],
        build_url=lambda port: f"http://127.0.0.1:{port}",
        service_name="fake",
        options=ProcessStartOptions(num_retries=2, timeout=10),
    )
    assert proc is launched_procs[1]
    assert bound_port == 14002
    assert len(http_kwargs) == 2
    assert terminated == [launched_procs[0]]


def test_start_with_retry_legacy_static_url_and_cmd(monkeypatch):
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

    launched_cmds, _, terminated, http_kwargs = _patch_first_http_failure(monkeypatch)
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
        assert len(http_kwargs) == 2
        assert all(kw["response_check"] is AzuriteStorageFixtureFactory._is_azurite_response for kw in http_kwargs)
        assert len(terminated) == 1

    assert len(terminated) == 2


def test_azurite_factory_https_without_ssl_test_support_verifies_tls_and_partial_exit(monkeypatch, tmp_path):
    monkeypatch.setattr(shutil, "which", lambda name: "/fake/azurite" if name == "azurite" else None)
    monkeypatch.setattr(azure_mod, "get_config_int", lambda _k: None)
    monkeypatch.setattr(azure_mod, "set_config_int", lambda _k, _v: None)
    monkeypatch.setattr(azure_mod, "unset_config_int", lambda _k: None)
    monkeypatch.setattr(
        GracefulProcessUtils, "start", staticmethod(lambda _cmd, **_kw: mock.MagicMock(poll=lambda: None))
    )
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(lambda _p: None))
    monkeypatch.setattr(utils_mod, "wait_for_server_to_come_up", lambda *_a, **_kw: None)

    checked_urls = []
    monkeypatch.setattr(
        AzuriteStorageFixtureFactory, "is_azurite", lambda self, url, timeout=60: checked_urls.append(url) or True
    )
    ok_dir = tmp_path / "https_ok"
    ok_dir.mkdir()
    with AzuriteStorageFixtureFactory(working_dir=str(ok_dir), use_ssl=True, ssl_test_support=False) as factory:
        assert checked_urls == [factory.endpoint_root]

    monkeypatch.setattr(AzuriteStorageFixtureFactory, "is_azurite", lambda self, url, timeout=60: False)
    fail_dir = tmp_path / "https_fail"
    fail_dir.mkdir()
    with pytest.raises(AssertionError, match="Azurite not started at"):
        with AzuriteStorageFixtureFactory(working_dir=str(fail_dir), use_ssl=True, ssl_test_support=False):
            pass

    # __exit__ before start succeeds (_p is None) must not fail on Azurite or Mongo.
    partial_dir = tmp_path / "partial"
    partial_dir.mkdir()
    AzuriteStorageFixtureFactory(working_dir=str(partial_dir), use_ssl=False, ssl_test_support=False).__exit__(
        None, None, None
    )
    mongo_dir = tmp_path / "mongo_partial"
    mongo_dir.mkdir()
    ManagedMongoDBServer(data_dir=str(mongo_dir)).__exit__(None, None, None)


def test_mongo_server_explicit_port_and_fresh_port_on_retry(monkeypatch, tmp_path):
    explicit = ManagedMongoDBServer(data_dir=str(tmp_path / "explicit"), port=27018)
    assert explicit._port == 27018
    assert explicit.mongo_uri == "mongodb://127.0.0.1:27018"

    launched_cmds, _, terminated, http_kwargs = _patch_first_http_failure(monkeypatch)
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
        assert len(http_kwargs) == 2
        assert all(kw["response_check"] is mongo_mod._is_mongo_http_response for kw in http_kwargs)
        assert len(terminated) == 1

    assert len(terminated) == 2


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

    # Running Popen sends CTRL_BREAK_EVENT, suppresses OSError, and falls back to p.terminate().
    running = mock.MagicMock(spec=subprocess.Popen)
    running.pid = 222
    running.poll.return_value = None
    GracefulProcessUtils.terminate(running)
    assert kill_calls == [(222, 1)]
    running.terminate.assert_called_once()

    # Running Popen reaped by CTRL_BREAK_EVENT must skip p.terminate().
    reaped = mock.MagicMock(spec=subprocess.Popen)
    reaped.pid = 333
    reaped.poll.side_effect = [None, 0]
    GracefulProcessUtils.terminate(reaped)
    assert kill_calls == [(222, 1), (333, 1)]
    reaped.terminate.assert_not_called()


def test_start_on_port_with_retry_rejects_foreign_listener_and_retries(monkeypatch):
    with contextlib.ExitStack() as stack:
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


def test_service_identity_response_checks(monkeypatch):
    azurite_resp = mock.MagicMock(
        headers=CaseInsensitiveDict({"Server": "Azurite-Blob/3.33.0", "X-Ms-Request-Id": "abc"})
    )
    missing_req_id = mock.MagicMock(headers=CaseInsensitiveDict({"Server": "Azurite-Blob/3.33.0"}))
    foreign_resp = mock.MagicMock(status_code=200, headers=CaseInsensitiveDict({"Server": "Werkzeug/3.1"}), text="ok")
    assert AzuriteStorageFixtureFactory._is_azurite_response(azurite_resp) is True
    assert AzuriteStorageFixtureFactory._is_azurite_response(missing_req_id) is False
    assert AzuriteStorageFixtureFactory._is_azurite_response(foreign_resp) is False

    mongo_resp = mock.MagicMock(
        status_code=200,
        text="It looks like you are trying to access MongoDB over HTTP on the native driver port.",
    )
    assert mongo_mod._is_mongo_http_response(mongo_resp) is True
    assert mongo_mod._is_mongo_http_response(foreign_resp) is False

    # Readiness probe must not follow HTTP redirects onto another server.
    get_kwargs = []
    monkeypatch.setattr(
        requests,
        "get",
        lambda url, **kw: get_kwargs.append(kw) or mock.MagicMock(status_code=200),
    )
    utils_mod.wait_for_server_to_come_up("http://127.0.0.1:12345", "svc", None, timeout=5)
    assert get_kwargs == [{"timeout": mock.ANY, "verify": False, "allow_redirects": False}]
