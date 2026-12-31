import concurrent.futures
import contextlib
import http.client
import multiprocessing
import os
import selectors
import socket
import ssl
import sys
import threading
import time
from tempfile import mkdtemp
from unittest import mock
from urllib.parse import urlsplit

import pytest
import requests
from arcticdb.storage_fixtures.s3 import (
    MotoGcpS3StorageFixtureFactory,
    MotoS3StorageFixtureFactory,
    _NoFqdnThreadedWSGIServer,
    _create_moto_server,
    _wait_for_bound_port,
    is_server_type,
    run_gcp_server,
    run_s3_server,
)
from arcticdb.storage_fixtures.utils import GracefulProcessUtils, wait_for_server_to_come_up


def _connect(endpoint_url):
    endpoint = urlsplit(endpoint_url)
    if endpoint.scheme == "https":
        return http.client.HTTPSConnection(endpoint.hostname, endpoint.port, context=ssl._create_unverified_context())
    return http.client.HTTPConnection(endpoint.hostname, endpoint.port)


def test_mock_server_keeps_connections_alive(s3_storage_factory: MotoS3StorageFixtureFactory):
    # A connection per request leaves a TIME_WAIT entry per request, which exhausts loopback ports on Windows CI
    conn = _connect(s3_storage_factory.endpoint)
    local_addresses = []

    def send(method, path, body=None, headers=None, **kwargs):
        conn.request(method, path, body, headers or {}, **kwargs)
        local_addresses.append(conn.sock.getsockname())
        response = conn.getresponse()
        return response.status, response.read()

    try:
        assert send("GET", "/whoami") == (200, b"Moto AWS S3")
        # Rejected before the body is read, so the server must skip the body to find the next request
        status, _ = send("PUT", "/bucket/key", b"x" * 100_000, {"x-amz-checksum-mode": "enabled"})
        assert status == 411
        assert send("GET", "/whoami") == (200, b"Moto AWS S3")
        # The same with a chunked body
        status, _ = send(
            "PUT", "/bucket/key", iter([b"x" * 50_000] * 2), {"x-amz-checksum-mode": "enabled"}, encode_chunked=True
        )
        assert status == 411
        assert send("GET", "/whoami") == (200, b"Moto AWS S3")
        # The mock's own responses have a body even for HEAD, which must not be sent ahead of the next response
        assert send("HEAD", "/whoami") == (200, b"")
        assert send("HEAD", "/bucket/key", headers={"x-amz-checksum-mode": "enabled"}) == (411, b"")
        assert send("GET", "/whoami") == (200, b"Moto AWS S3")
    finally:
        conn.close()
    assert len(set(local_addresses)) == 1, local_addresses


@contextlib.contextmanager
def _serve_with_keep_alive_handler(app):
    server = _create_moto_server(app, 0, None, None)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    # A swallowed request would otherwise hang until the server times the connection out
    conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
    try:
        yield conn
    finally:
        conn.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def test_mock_server_disables_nagle():
    # A response goes out in two sends, headers then body. With Nagle on, a kept-alive connection holds the body back
    # until the client ACKs the headers, which Linux delays by 40ms, so every request would take 40ms
    def nodelay_app(environ, start_response):
        nodelay = environ["werkzeug.socket"].getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"on" if nodelay else b"off"]

    with _serve_with_keep_alive_handler(nodelay_app) as conn:
        conn.request("GET", "/")
        assert conn.getresponse().read() == b"on"


def test_mock_server_does_not_wait_for_more_request_data(monkeypatch):
    # After each response werkzeug waits up to 10ms for more request data to discard. On a kept-alive connection the
    # next request is only read after that wait, so every request would take 10ms longer
    def hello_app(environ, start_response):
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"hello"]

    timed_out_selects = []

    class RecordingSelector(selectors.DefaultSelector):
        def select(self, timeout=None):
            events = super().select(timeout)
            if not events:
                timed_out_selects.append(timeout)
            return events

    # Process-wide, but in this process only werkzeug's drain creates selectors while the test runs
    monkeypatch.setattr(selectors, "DefaultSelector", RecordingSelector)
    with _serve_with_keep_alive_handler(hello_app) as conn:
        for _ in range(3):
            conn.request("GET", "/")
            assert conn.getresponse().read() == b"hello"
    assert timed_out_selects == []


def _serve_s3_logging_to(stderr_path, verbose, port_conn):
    os.environ["ARCTICDB_MOTO_VERBOSE"] = verbose
    sys.stderr = open(stderr_path, "w", buffering=1)
    run_s3_server(0, None, None, port_conn=port_conn)


def _start_s3_server_logging_to(stderr_path, verbose):
    ctx = multiprocessing.get_context("spawn")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    server = None
    try:
        with parent_conn:
            with child_conn:
                proc = ctx.Process(target=_serve_s3_logging_to, args=(str(stderr_path), verbose, child_conn))
                proc.start()
                server = proc
            port = _wait_for_bound_port(parent_conn, server, service_name="moto", timeout=120)
        wait_for_server_to_come_up(f"http://127.0.0.1:{port}/whoami", "moto", server, timeout=60)
        return server, port
    except BaseException:
        if server is not None:
            _stop(server)
        raise


def _stop(server):
    server.terminate()
    server.join(30)
    if server.is_alive():
        server.kill()
        server.join(30)


@pytest.mark.parametrize("verbose", ["", "1"])
def test_mock_server_logs_errors_and_requests_only_when_verbose(verbose, tmp_path):
    stderr_path = tmp_path / "server_stderr.log"
    server, port = _start_s3_server_logging_to(stderr_path, verbose)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=60) as raw:
            raw.sendall(b"NOT-HTTP\r\n\r\n")
            # The server closes the connection once it has logged the error
            while raw.recv(1024):
                pass
    finally:
        _stop(server)

    stderr = stderr_path.read_text()
    assert "Bad request syntax ('NOT-HTTP')" in stderr, stderr
    assert ('"GET /whoami HTTP/1.1" 200' in stderr) == bool(verbose), stderr


def test_mock_server_bind_does_not_call_getfqdn(monkeypatch):
    # HTTPServer.server_bind() calls socket.getfqdn(), which stalls ~35.5s x 2 on macOS CI runners
    def fail_getfqdn(*args, **kwargs):
        raise AssertionError(f"socket.getfqdn must not be called (args={args}, kwargs={kwargs})")

    monkeypatch.setattr(socket, "getfqdn", fail_getfqdn)

    def hello_app(environ, start_response):
        start_response("200 OK", [("Content-Type", "text/plain"), ("Content-Length", "2")])
        return [b"ok"]

    server = _create_moto_server(hello_app, 0, None, None)
    assert server.multithread is True
    assert server.server_address[0] == "127.0.0.1"
    assert server.server_port > 0

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        conn = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            conn.request("GET", "/")
            response = conn.getresponse()
            assert response.status == 200
            assert response.read() == b"ok"
        finally:
            conn.close()

        # Also exercise the request-handler error/logging path while getfqdn is poisoned
        with socket.create_connection(("127.0.0.1", server.server_port), timeout=10) as raw:
            raw.sendall(b"NOT-HTTP\r\n\r\n")
            while raw.recv(1024):
                pass
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def test_run_server_accepts_legacy_three_arg_signature(monkeypatch):
    bound_ports = []

    def fake_serve_forever(self):
        bound_ports.append(self.server_port)
        self.server_close()

    monkeypatch.setattr(_NoFqdnThreadedWSGIServer, "serve_forever", fake_serve_forever)
    run_s3_server(0, None, None)
    run_gcp_server(0, None, None)
    assert len(bound_ports) == 2
    assert all(p > 0 for p in bound_ports)


def test_mock_server_starts_quickly_without_sleep(monkeypatch):
    sleeps = []
    real_sleep = time.sleep

    def recording_sleep(seconds):
        sleeps.append(seconds)
        real_sleep(seconds)

    monkeypatch.setattr(time, "sleep", recording_sleep)

    s3_factory = MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False)
    assert s3_factory.endpoint == ""
    assert "MotoS3StorageFixtureFactory" in str(s3_factory)

    t0 = time.monotonic()
    with s3_factory:
        s3_elapsed = time.monotonic() - t0
        assert s3_elapsed < 60.0, f"Moto S3 startup took {s3_elapsed:.2f}s"
        assert s3_factory.port > 0
        resp = requests.get(f"{s3_factory.endpoint}/whoami", timeout=10)
        assert resp.status_code == 200
        assert resp.text == "Moto AWS S3"

    t1 = time.monotonic()
    with MotoGcpS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False) as gcp_factory:
        gcp_elapsed = time.monotonic() - t1
        assert gcp_elapsed < 60.0, f"Moto GCP startup took {gcp_elapsed:.2f}s"
        assert gcp_factory.port > 0
        resp = requests.get(f"{gcp_factory.endpoint}/whoami", timeout=10)
        assert resp.status_code == 200
        assert resp.text == "Moto GCP"

    assert all(duration < 5.0 for duration in sleeps), f"Unexpected long sleep during startup: {sleeps}"


def _pick_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_mock_server_explicit_port():
    factory = None
    explicit_port = 0
    for _ in range(3):  # Another process can claim the probed port before Moto binds it
        explicit_port = _pick_free_loopback_port()
        candidate = MotoS3StorageFixtureFactory(
            use_ssl=False, ssl_test_support=False, bucket_versioning=False, port=explicit_port
        )
        assert candidate.endpoint == f"http://127.0.0.1:{explicit_port}"
        assert f"endpoint=http://127.0.0.1:{explicit_port}" in str(candidate)
        try:
            candidate.__enter__()
            factory = candidate
            break
        except AssertionError:
            candidate.__exit__(None, None, None)
    assert factory is not None, "Failed to start MotoS3StorageFixtureFactory on an explicit port"
    try:
        assert factory.port == explicit_port
        resp = requests.get(f"{factory.endpoint}/whoami", timeout=10)
        assert resp.status_code == 200
        assert resp.text == "Moto AWS S3"
    finally:
        factory.__exit__(None, None, None)


def _exit_immediately(*_args):
    sys.exit(1)


def test_mock_server_fails_fast_if_child_exits_before_bind():
    factory = MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False)
    factory._server_target = _exit_immediately
    t0 = time.monotonic()
    try:
        with pytest.raises(AssertionError, match="died before reporting its bound port"):
            factory._start_server()
        assert time.monotonic() - t0 < 60.0
    finally:
        factory.__exit__(None, None, None)
    assert factory._p is None
    assert factory.working_dir is None


@pytest.mark.parametrize(
    "exc_factory,expected_attempts,expected_match",
    [
        (lambda attempt: AssertionError(f"simulated startup failure {attempt}"), 5, "simulated startup failure 5"),
        (lambda _attempt: KeyboardInterrupt(), 1, None),
    ],
)
def test_mock_server_safe_enter_retries_and_cleans_up_on_exhaustion(
    monkeypatch, tmp_path, exc_factory, expected_attempts, expected_match
):
    created_dirs = []
    terminated = []
    attempts = 0
    expected_exc = type(exc_factory(1))

    def failing_start_server(self):
        nonlocal attempts
        attempts += 1
        self.working_dir = mkdtemp(dir=str(tmp_path), prefix=f"attempt_{attempts}_")
        created_dirs.append(self.working_dir)
        self._p = mock.MagicMock()
        raise exc_factory(attempts)

    monkeypatch.setattr(MotoS3StorageFixtureFactory, "_start_server", failing_start_server)
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(terminated.append))

    factory = MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False)
    with pytest.raises(expected_exc, match=expected_match):
        factory.__enter__()

    assert attempts == expected_attempts
    assert len(terminated) == expected_attempts
    assert all(not os.path.exists(d) for d in created_dirs)
    assert factory._p is None
    assert factory.working_dir is None


def test_mock_server_cleans_up_working_dir_if_process_start_raises(monkeypatch):
    terminated = []
    monkeypatch.setattr(GracefulProcessUtils, "terminate", staticmethod(terminated.append))

    class _FailingProcess:
        def start(self):
            raise OSError("spawn failed")

    real_ctx = multiprocessing.get_context("spawn")
    fake_ctx = mock.MagicMock()
    fake_ctx.Pipe.side_effect = lambda **kw: real_ctx.Pipe(**kw)
    fake_ctx.Process.return_value = _FailingProcess()
    monkeypatch.setattr(multiprocessing, "get_context", lambda _method: fake_ctx)

    factory = MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False)
    with pytest.raises(OSError, match="spawn failed"):
        factory.__enter__()

    assert terminated == []
    assert factory._p is None
    assert factory.working_dir is None


def test_is_server_type_returns_false_on_connection_error(monkeypatch):
    def fail_get(*_args, **_kwargs):
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(requests, "get", fail_get)
    assert is_server_type("http://127.0.0.1:1/whoami", "S3") is False


def test_concurrent_moto_server_starts_get_distinct_ports():
    num_servers = 6
    factories = []
    factories_lock = threading.Lock()

    def start_one():
        factory = MotoS3StorageFixtureFactory(use_ssl=False, ssl_test_support=False, bucket_versioning=False)
        factory.__enter__()
        with factories_lock:
            factories.append(factory)
        return factory

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=num_servers) as pool:
            futures = [pool.submit(start_one) for _ in range(num_servers)]
            for future in futures:
                future.result()

        ports = [f.port for f in factories]
        assert len(set(ports)) == num_servers, f"Expected {num_servers} distinct ports, got {ports}"
        for factory in factories:
            resp = requests.get(f"{factory.endpoint}/whoami", timeout=10)
            assert resp.status_code == 200
            assert resp.text == "Moto AWS S3"
    finally:
        for factory in factories:
            factory.__exit__(None, None, None)
