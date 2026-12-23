"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import errno
import logging
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import warnings
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Collection, Dict, Iterator, Optional, Tuple, TypeVar, Union

import requests
import trustme

_WINDOWS = sys.platform == "win32"
_MACOS = sys.platform.lower().startswith("darwin")
_LINUX = sys.platform.lower().startswith("linux")
_DEBUG = os.getenv("ACTIONS_RUNNER_DEBUG", default=None) in (1, "True")

logger = logging.getLogger("Utils")

# OS locks rather than a marker file: they are released automatically if the holding process dies.
if _WINDOWS:
    import msvcrt

    def _lock_file(f):
        f.seek(0)
        while True:
            try:
                msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
                return
            except OSError as e:  # LK_LOCK gives up with EDEADLOCK after about 10 s
                if e.errno != errno.EDEADLOCK:
                    raise

    def _unlock_file(f):
        f.seek(0)
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _lock_file(f):
        fcntl.flock(f, fcntl.LOCK_EX)

    def _unlock_file(f):
        fcntl.flock(f, fcntl.LOCK_UN)


_FILE_THREAD_LOCKS_GUARD = threading.Lock()
_FILE_THREAD_LOCKS: Dict[Path, threading.Lock] = {}


def _thread_lock_for(path: Path) -> threading.Lock:
    resolved = path.resolve()
    with _FILE_THREAD_LOCKS_GUARD:
        lock = _FILE_THREAD_LOCKS.get(resolved)
        if lock is None:
            lock = threading.Lock()
            _FILE_THREAD_LOCKS[resolved] = lock
        return lock


@contextmanager
def exclusive_file_lock(lock_path: Union[Path, str, os.PathLike]) -> Iterator[None]:
    """Acquire a thread- and process-exclusive OS lock on ``lock_path``."""
    path = Path(lock_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with _thread_lock_for(path):
        with open(path, "a+b") as f:
            _lock_file(f)
            try:
                yield
            finally:
                _unlock_file(f)


def _ephemeral_port_lock_path() -> Path:
    suffix = f"-{os.getuid()}" if hasattr(os, "getuid") else ""
    return Path(tempfile.gettempdir()) / f"arcticdb-ephemeral-port{suffix}.lock"


def ephemeral_port_lock(lock_path: Optional[Union[Path, str, os.PathLike]] = None) -> AbstractContextManager[None]:
    """Serialize port allocation and child bind across threads and processes (e.g. pytest-xdist workers)."""
    return exclusive_file_lock(lock_path or _ephemeral_port_lock_path())


def get_ephemeral_port(seed: int = 0, *, exclude: Collection[int] = ()) -> int:
    """Return an unbound IPv4 loopback TCP port.

    ``seed`` is accepted for backward compatibility with older callers and ignored.
    """
    del seed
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


def _poll_until_ready(
    process: Optional[ProcessUnion],
    service: str,
    probe: Callable[[float], bool],
    timeout: float,
    sleep: float,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        remaining = _remaining_or_raise(deadline, process, service)
        if probe(remaining):
            assert _is_process_alive(process), f"{service} process died shortly after start up"
            return
        time.sleep(min(sleep, _remaining_or_raise(deadline, process, service)))


def wait_for_tcp_port(
    host: str,
    port: int,
    service: str,
    process: Optional[ProcessUnion],
    *,
    timeout: float = 20,
) -> None:
    def _probe(remaining: float) -> bool:
        try:
            with socket.create_connection((host, port), timeout=min(0.5, remaining)):
                return True
        except OSError:
            return False

    _poll_until_ready(process, service, _probe, timeout, sleep=0.05)


# Cap lock-held TCP wait so one wedged child cannot starve parallel xdist workers for the full 240s timeout.
_TCP_BIND_TIMEOUT_SEC = 30.0
_T = TypeVar("_T")


@dataclass(frozen=True)
class ProcessStartOptions:
    """Configuration for ``GracefulProcessUtils.start_on_port_with_retry``.

    When ``port`` is ``None`` or ``0``, a fresh ephemeral port is allocated per attempt under
    ``ephemeral_port_lock()``; a positive ``port`` is reused across retries without acquiring the lock.
    """

    port: Optional[int] = None
    # Extra retry beyond legacy 2 handles transient port-bind races across parallel xdist workers.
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
    @contextmanager
    def _terminate_on_error(p: subprocess.Popen) -> Iterator[subprocess.Popen]:
        try:
            yield p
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

        def _attempt() -> subprocess.Popen:
            with GracefulProcessUtils._terminate_on_error(GracefulProcessUtils.start(process_start_cmd, **kwargs)) as p:
                wait_for_server_to_come_up(url, service_name, p, timeout=timeout)
                return p

        return GracefulProcessUtils._retry_attempts(num_retries, service_name, _attempt)

    @staticmethod
    def start_on_port_with_retry(
        build_cmd: Callable[[int], Union[str, list]],
        build_url: Callable[[int], str],
        service_name: str,
        *,
        options: ProcessStartOptions = ProcessStartOptions(),
        **kwargs,
    ) -> Tuple[subprocess.Popen, int]:
        """Start a process on an explicit or freshly allocated ephemeral port, retrying on startup failure.

        When ``options.port`` is unset or 0, allocates a fresh IPv4 loopback port per attempt under
        ``ephemeral_port_lock()`` held until the child accepts TCP connections (bounded by ``_TCP_BIND_TIMEOUT_SEC``).
        Pass ``options.response_check`` to verify the listening service's response so an unrelated service on the same
        port cannot satisfy readiness. Returns ``(process, port)``.
        """
        tried_ports: set = set()

        def _attempt() -> Tuple[subprocess.Popen, int]:
            if options.port:
                with GracefulProcessUtils._terminate_on_error(
                    GracefulProcessUtils.start(build_cmd(options.port), **kwargs)
                ) as p:
                    wait_for_server_to_come_up(
                        build_url(options.port),
                        service_name,
                        p,
                        timeout=options.timeout,
                        response_check=options.response_check,
                    )
                    return p, options.port

            with ephemeral_port_lock():
                attempt_deadline = time.monotonic() + options.timeout
                attempt_port = get_ephemeral_port(exclude=tried_ports)
                tried_ports.add(attempt_port)
                # Terminate before releasing the lock so a slow-starting child cannot bind attempt_port late.
                with GracefulProcessUtils._terminate_on_error(
                    GracefulProcessUtils.start(build_cmd(attempt_port), **kwargs)
                ) as p:
                    wait_for_tcp_port(
                        "127.0.0.1",
                        attempt_port,
                        service_name,
                        p,
                        timeout=min(_TCP_BIND_TIMEOUT_SEC, attempt_deadline - time.monotonic()),
                    )
            with GracefulProcessUtils._terminate_on_error(p):
                wait_for_server_to_come_up(
                    build_url(attempt_port),
                    service_name,
                    p,
                    timeout=attempt_deadline - time.monotonic(),
                    response_check=options.response_check,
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
    def _stop_if_exited(p: ProcessUnion) -> bool:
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
        if GracefulProcessUtils._stop_if_exited(p):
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
    def _probe(remaining: float) -> bool:
        try:
            response = requests.get(
                url, timeout=min(req_timeout, remaining), verify=False  # noqa: S501
            )  # head() confuses Mongo
        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ):
            return False
        if response_check is not None:
            return response_check(response)
        return response.status_code < 500  # We might not have permission, so not requiring 2XX response

    _poll_until_ready(process, service, _probe, timeout, sleep)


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
