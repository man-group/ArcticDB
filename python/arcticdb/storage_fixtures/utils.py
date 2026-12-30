"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import logging
import multiprocessing
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import warnings
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from typing import Any, Callable, Collection, Dict, Optional, Tuple, TypeVar, Union

import requests
import trustme

_WINDOWS = sys.platform == "win32"
_MACOS = sys.platform.lower().startswith("darwin")
_LINUX = sys.platform.lower().startswith("linux")
_DEBUG = os.getenv("ACTIONS_RUNNER_DEBUG", default=None) in (1, "True")

logger = logging.getLogger("Utils")

# Disjoint port pool strictly above Azurite defaults (10000-10002), strictly below MongoDB default (27017),
# and strictly below Linux (32768-60999) and macOS/Windows (49152-65535) OS ephemeral ranges.
_PORT_POOL_START = 12000
_PORT_SLICE_SIZE = 200
_PORT_SLICE_COUNT = 75  # 12000..26999 (15,000 ports)

_PORT_ALLOC_LOCK = threading.Lock()
_PORT_SLICE_CURSORS: Dict[Tuple[int, int], int] = {}

_T = TypeVar("_T")


def _worker_port_slot() -> int:
    worker = os.getenv("PYTEST_XDIST_WORKER", "")
    if worker.startswith("gw") and worker[2:].isdigit():
        return int(worker[2:]) % _PORT_SLICE_COUNT
    return os.getpid() % _PORT_SLICE_COUNT


def _is_port_bindable(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        if _WINDOWS and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def _os_ephemeral_port(exclude: Collection[int]) -> int:
    held = []
    try:
        for _ in range(len(exclude) + 1):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            held.append(s)
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            if port not in exclude:
                return port
    finally:
        for s in held:
            s.close()
    raise RuntimeError("Cannot find a free ephemeral port")


def get_ephemeral_port(seed: int = 0, *, exclude: Collection[int] = ()) -> int:
    """Return an unbound IPv4 loopback TCP port from this worker's disjoint port slice.

    ``seed`` is accepted for backward compatibility with older callers and ignored.
    """
    del seed
    slot = _worker_port_slot()
    slice_start = _PORT_POOL_START + slot * _PORT_SLICE_SIZE
    cursor_key = (os.getpid(), slot)
    with _PORT_ALLOC_LOCK:
        offset = _PORT_SLICE_CURSORS.get(cursor_key)
        if offset is None:
            offset = secrets.randbelow(_PORT_SLICE_SIZE)
        for step in range(_PORT_SLICE_SIZE):
            candidate_offset = (offset + step) % _PORT_SLICE_SIZE
            port = slice_start + candidate_offset
            if port not in exclude and _is_port_bindable(port):
                _PORT_SLICE_CURSORS[cursor_key] = (candidate_offset + 1) % _PORT_SLICE_SIZE
                return port
        _PORT_SLICE_CURSORS[cursor_key] = offset
    return _os_ephemeral_port(exclude)


ProcessUnion = Union[multiprocessing.Process, subprocess.Popen]


def _is_process_alive(process: Optional[ProcessUnion]) -> bool:
    if process is None:
        return True
    return process.poll() is None if isinstance(process, subprocess.Popen) else process.is_alive()


def _remaining_or_raise(deadline: float, process: Optional[ProcessUnion], service: str) -> float:
    assert _is_process_alive(process), f"{service} process died shortly after start up"
    remaining = deadline - time.monotonic()
    assert remaining > 0, f"Timed out waiting for {service} process to start"
    return remaining


@dataclass(frozen=True)
class ProcessStartOptions:
    """Configuration for ``GracefulProcessUtils.start_on_port_with_retry``.

    When ``port`` is ``None`` or ``0``, a fresh port is allocated from this worker's disjoint slice per attempt;
    a positive ``port`` is reused across retries.
    """

    port: Optional[int] = None
    # Extra retry beyond legacy 2 handles transient port-bind collisions.
    num_retries: int = 3
    timeout: float = 240
    response_check: Optional[Callable[[requests.Response], bool]] = None


class GracefulProcessUtils:
    """Static util functions to start & terminate a process gracefully."""

    @staticmethod
    def start(cmd, **kwargs):
        """Start the subprocess with flags so it can be gracefully ``terminate``d even on Windows"""
        if isinstance(cmd, str) and not kwargs.get("shell"):
            cmd = cmd.split()
        print("About to run:", cmd)
        creation_flags = subprocess.CREATE_NEW_PROCESS_GROUP if _WINDOWS else 0
        return subprocess.Popen(cmd, creationflags=creation_flags, **kwargs)

    @staticmethod
    def _retry_attempts(num_retries: int, service_name: str, attempt: Callable[[], _T]) -> _T:
        last_error: Optional[AssertionError] = None
        for _ in range(num_retries):  # retry in case of connection or port bind problems
            try:
                return attempt()
            except AssertionError as ex:
                last_error = ex
                logger.error(ex)
        raise last_error or AssertionError(f"Failed to start {service_name} after {num_retries} attempts")

    @staticmethod
    def _start_and_wait(
        cmd: Union[str, list],
        url: str,
        service_name: str,
        *,
        timeout: float,
        response_check: Optional[Callable[[requests.Response], bool]] = None,
        popen_kwargs: Dict[str, Any],
    ) -> subprocess.Popen:
        p = GracefulProcessUtils.start(cmd, **popen_kwargs)
        try:
            wait_for_server_to_come_up(url, service_name, p, timeout=timeout, response_check=response_check)
            return p
        except BaseException:
            GracefulProcessUtils.terminate(p)
            raise

    @staticmethod
    def start_with_retry(
        url: str,
        service_name: str,
        num_retries: int,
        timeout: int,
        process_start_cmd: Union[str, list],
        **kwargs,
    ) -> subprocess.Popen:
        """Attempts to start the process up to specified times.

        Each time will wait for service to be available at specified url up to the specified timeout.
        """
        return GracefulProcessUtils._retry_attempts(
            num_retries,
            service_name,
            lambda: GracefulProcessUtils._start_and_wait(
                process_start_cmd, url, service_name, timeout=timeout, popen_kwargs=kwargs
            ),
        )

    @staticmethod
    def start_on_port_with_retry(
        build_cmd: Callable[[int], Union[str, list]],
        build_url: Callable[[int], str],
        service_name: str,
        *,
        options: ProcessStartOptions = ProcessStartOptions(),
        **kwargs,
    ) -> Tuple[subprocess.Popen, int]:
        """Start a process on an explicit or freshly allocated port, retrying on startup failure.

        When ``options.port`` is unset or 0, allocates a fresh IPv4 loopback port from this worker's disjoint slice per
        attempt. Pass ``options.response_check`` to verify the listening service's response so an unrelated service on
        the same port cannot satisfy readiness. Returns ``(process, port)``.
        """
        tried_ports: set = set()

        def _attempt() -> Tuple[subprocess.Popen, int]:
            attempt_port = options.port or get_ephemeral_port(exclude=tried_ports)
            if not options.port:
                tried_ports.add(attempt_port)
            p = GracefulProcessUtils._start_and_wait(
                build_cmd(attempt_port),
                build_url(attempt_port),
                service_name,
                timeout=options.timeout,
                response_check=options.response_check,
                popen_kwargs=kwargs,
            )
            return p, attempt_port

        return GracefulProcessUtils._retry_attempts(options.num_retries, service_name, _attempt)

    @staticmethod
    def wait(p: ProcessUnion, timeout_sec: int):
        try:
            if isinstance(p, multiprocessing.Process):
                p.join(timeout=timeout_sec)
                exitcode = p.exitcode
            else:
                exitcode = p.wait(timeout=timeout_sec)
        except Exception:
            exitcode = None
        return exitcode

    @staticmethod
    def _exited_or_stopped_via_ctrl_break(p: ProcessUnion) -> bool:
        if not isinstance(p, subprocess.Popen):
            return False
        if p.poll() is not None:
            return True
        if not _WINDOWS:
            return False
        # On windows p.terminate() == p.kill(), so close the console first to give the process a chance to clean up
        # https://learn.microsoft.com/en-us/windows/console/generateconsolectrlevent
        try:
            os.kill(p.pid, signal.CTRL_BREAK_EVENT)
            GracefulProcessUtils.wait(p, 2)
        except OSError:
            pass
        return p.poll() is not None

    @staticmethod
    def terminate(p: ProcessUnion):
        """If the argument is a ``subprocess``, it must be created using ``start()``.
        Otherwise, on Windows, the CTRL_BREAK_EVENT will terminate all processes connected to the same terminal,
        including any parent process."""
        if GracefulProcessUtils._exited_or_stopped_via_ctrl_break(p):
            return
        try:
            p.terminate()
        except Exception as e:
            logger.debug("Ignoring error during process terminate: %s", e)
        exitcode = GracefulProcessUtils.wait(p, 2)
        if _WINDOWS or exitcode is not None:
            return
        if p.pid is not None:
            try:
                p.kill()
            except OSError as e:
                logger.debug("Ignoring error during process kill: %s", e)
            GracefulProcessUtils.wait(p, 2)


def wait_for_server_to_come_up(
    url: str,
    service: str,
    process: Optional[ProcessUnion],
    *,
    timeout: float = 20,
    sleep: float = 0.2,
    req_timeout: float = 1,
    response_check: Optional[Callable[[requests.Response], bool]] = None,
):
    deadline = time.monotonic() + timeout
    while True:
        remaining = _remaining_or_raise(deadline, process, service)
        try:
            response = requests.get(
                url, timeout=min(req_timeout, remaining), verify=False, allow_redirects=False  # noqa: S501
            )  # head() confuses Mongo
            matched = response_check(response) if response_check is not None else response.status_code < 500
            if matched:
                assert _is_process_alive(process), f"{service} process died shortly after start up"
                return
        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ):
            pass
        time.sleep(min(sleep, _remaining_or_raise(deadline, process, service)))


class ExceptionInCleanUpWarning(Warning):
    pass


@dataclass
class handle_cleanup_exception(AbstractContextManager):
    """Provides uniform warning containing the given arguments for exceptions in cleanup/__exit__ calls."""

    fixture: Any
    item: Any = ""
    consequence: str = ""
    had_exception: bool = field(default=False, repr=False)

    def __exit__(self, exc_type, e, _):
        if exc_type:
            self.had_exception = True
            warning = ExceptionInCleanUpWarning(f"Error while cleaning up {self}: {exc_type.__qualname__}: {e}")
            warning.__cause__ = e
            warnings.warn(warning)
            return not _DEBUG


def safer_rmtree(fixture, path):
    """Compared to ``shutil.rmtree(ignore_errors=False)`` this will log a warning, so we know something is buggy"""
    handler = handle_cleanup_exception(fixture, "files", consequence="Disk might fill up")
    with handler:
        shutil.rmtree(path, ignore_errors=False)
    if handler.had_exception:
        time.sleep(1)
        with handler:  # Even with ignore_errors=True, rmtree might still throw on Windows....
            shutil.rmtree(path, ignore_errors=True)


def get_ca_cert_for_testing(working_dir):
    key_file = os.path.join(working_dir, "key.pem")
    cert_file = os.path.join(working_dir, "cert.pem")
    client_cert_file = os.path.join(working_dir, "client.pem")
    ca = trustme.CA()
    # 127.0.0.1 as well as the name: fixtures connect by IPv4 literal to avoid the ~2s ::1 fallback on Windows
    server_cert = ca.issue_cert("localhost", "127.0.0.1")
    server_cert.private_key_pem.write_to_path(key_file)
    server_cert.cert_chain_pems[0].write_to_path(cert_file)
    ca.cert_pem.write_to_path(client_cert_file)
    # Create the sym link for curl CURLOPT_CAPATH option; rehash only available on openssl >=1.1.1
    subprocess.run(
        f'ln -s "{client_cert_file}" "$(openssl x509 -hash -noout -in "{client_cert_file}")".0',
        cwd=working_dir,
        shell=True,
    )
    return ca, key_file, cert_file, client_cert_file  # Need to keep ca alive to authenticate the cert
