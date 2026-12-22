"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import argparse
import email.utils
import http.client
import io
import json
import math
import os
import random
import re
import shutil
import ssl
import stat
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath, PureWindowsPath

GITHUB_API_ORIGIN = "https://api.github.com"
GITHUB_API_VERSION = "2022-11-28"
USER_AGENT = "arcticdb-ci"
MAX_JOB_PAGES = 10
MAX_GRACE_POLLS = 3
MAX_TRANSIENT_FAILURES = 5
REQUEST_TIMEOUT_SECONDS = 60
JITTER_LOW = 0.8
JITTER_HIGH = 1.2
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
FAIL_CONCLUSIONS = frozenset({"failure", "cancelled", "timed_out", "action_required", "startup_failure", "stale"})


class WaitError(Exception):
    """Non-retryable failure while waiting for or extracting a workflow artifact."""


class _TransientError(Exception):
    """Internal marker for retryable transient failures (e.g. 404 during artifact overwrite)."""


@dataclass(frozen=True)
class WaitConfig:
    repo: str
    run_id: str
    run_attempt: int
    artifact_name: str
    job_name: str
    out_dir: Path | None = None
    timeout: int = 3000
    poll_interval: float = 25.0
    wait_for_step: str = ""
    post_step_delay: float = 0.0

    def __post_init__(self) -> None:
        parts = self.repo.split("/")
        if not REPO_RE.fullmatch(self.repo) or any(part in ("", ".", "..") for part in parts):
            raise WaitError(f"Invalid repository {self.repo!r}: expected owner/repo format")
        if not (self.run_id.isascii() and self.run_id.isdigit()):
            raise WaitError(f"Invalid run_id {self.run_id!r}: expected ASCII digits")
        if self.run_attempt < 1:
            raise WaitError(f"Invalid run_attempt {self.run_attempt!r}: must be >= 1")
        if self.timeout < 0:
            raise WaitError(f"Invalid timeout {self.timeout!r}: must be >= 0")
        if not math.isfinite(self.poll_interval) or self.poll_interval < 0:
            raise WaitError(f"Invalid poll_interval {self.poll_interval!r}: must be finite and >= 0")
        self._validate_mode()

    def _validate_mode(self) -> None:
        if not math.isfinite(self.post_step_delay) or self.post_step_delay < 0:
            raise WaitError(f"Invalid post_step_delay {self.post_step_delay!r}: must be finite and >= 0")
        if self.post_step_delay > 0 and not self.wait_for_step:
            raise WaitError("post_step_delay requires wait_for_step")
        if not self.wait_for_step:
            if not self.artifact_name:
                raise WaitError("artifact_name is required unless wait_for_step is set")
            if self.out_dir is None:
                raise WaitError("out_dir is required unless wait_for_step is set")

    @property
    def target_description(self) -> str:
        return f"step {self.wait_for_step!r}" if self.wait_for_step else f"artifact {self.artifact_name!r}"

    def run_api_url(self, suffix: str) -> str:
        repo = urllib.parse.quote(self.repo, safe="/")
        return f"{GITHUB_API_ORIGIN}/repos/{repo}/actions/runs/{self.run_id}/{suffix}"


@dataclass
class PollState:
    grace_polls_used: int = 0
    consecutive_failures: int = 0
    artifact_misses: int = 0
    min_producer_started_at: datetime | None = None
    step_reached_at: float | None = None


def _redact_url(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def _is_same_origin(url_a: str, url_b: str) -> bool:
    parts_a = urllib.parse.urlsplit(url_a)
    parts_b = urllib.parse.urlsplit(url_b)
    return parts_a.scheme.lower() == parts_b.scheme.lower() and parts_a.netloc.lower() == parts_b.netloc.lower()


def _strip_auth_headers(request: urllib.request.Request) -> None:
    request.headers = {k: v for k, v in request.headers.items() if k.lower() != "authorization"}
    request.unredirected_hdrs = {k: v for k, v in request.unredirected_hdrs.items() if k.lower() != "authorization"}


class AuthStrippingRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Strip Authorization on cross-origin redirects (e.g. GitHub API to Azure Blob)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        _validate_https_url(newurl)
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is not None and not _is_same_origin(req.full_url, newurl):
            _strip_auth_headers(new_req)
        return new_req


def build_opener() -> urllib.request.OpenerDirector:
    return urllib.request.build_opener(AuthStrippingRedirectHandler())


def get_token() -> str:
    token = (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or "").strip()
    if not token:
        raise WaitError("Missing GitHub token: set GH_TOKEN or GITHUB_TOKEN")
    return token


def _validate_https_url(url: str) -> None:
    scheme = urllib.parse.urlsplit(url).scheme.lower()
    if scheme != "https":
        raise WaitError(f"Refusing non-HTTPS URL: {_redact_url(url)}")


def _github_headers(token: str, accept: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": accept,
        "X-GitHub-Api-Version": GITHUB_API_VERSION,
        "User-Agent": USER_AGENT,
    }


def _get_header_ci(headers: Mapping[str, str] | None, name: str) -> str | None:
    if headers is None:
        return None
    target = name.lower()
    for key, value in headers.items():
        if str(key).lower() == target:
            return str(value)
    return None


def _parse_iso8601(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_error(exc: BaseException) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        url = _redact_url(exc.url) if getattr(exc, "url", None) else ""
        if url:
            return f"HTTP Error {exc.code}: {exc.reason} ({url})"
        return f"HTTP Error {exc.code}: {exc.reason}"
    return str(exc)


def _http_get_bytes(opener: urllib.request.OpenerDirector, url: str, headers: dict[str, str]) -> bytes:
    _validate_https_url(url)
    req = urllib.request.Request(url, headers=headers, method="GET")  # noqa: S310
    with opener.open(req, timeout=REQUEST_TIMEOUT_SECONDS) as resp:
        return resp.read()


def _http_get_json(opener: urllib.request.OpenerDirector, url: str, token: str) -> dict:
    body = _http_get_bytes(opener, url, _github_headers(token, "application/vnd.github+json"))
    data = json.loads(body.decode("utf-8"))
    if not isinstance(data, dict):
        raise WaitError(f"Unexpected JSON response from {_redact_url(url)}")
    return data


def _is_rate_limit_403(exc: urllib.error.HTTPError) -> bool:
    return exc.code == 403 and (
        _get_header_ci(exc.headers, "X-RateLimit-Remaining") == "0"
        or _get_header_ci(exc.headers, "Retry-After") is not None
    )


def _is_transient_error(exc: BaseException) -> bool:
    if isinstance(exc, _TransientError):
        return True
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code == 429 or _is_rate_limit_403(exc) or 500 <= exc.code < 600
    return isinstance(
        exc,
        (
            urllib.error.URLError,
            TimeoutError,
            ConnectionError,
            http.client.HTTPException,
            ssl.SSLError,
            zipfile.BadZipFile,
        ),
    )


def _parse_retry_after(retry_after: str, now_wall: float) -> float | None:
    try:
        return max(0.0, float(retry_after))
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(retry_after)
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(0.0, dt.timestamp() - now_wall)


def _retry_delay_from_error(exc: BaseException, now_wall: float) -> float | None:
    if not isinstance(exc, urllib.error.HTTPError) or exc.headers is None:
        return None
    retry_after = _get_header_ci(exc.headers, "Retry-After")
    if retry_after is not None:
        delay = _parse_retry_after(retry_after, now_wall)
        return max(1.0, delay) if delay is not None else None
    reset_at = _get_header_ci(exc.headers, "X-RateLimit-Reset")
    if reset_at is None or not (exc.code == 429 or _is_rate_limit_403(exc)):
        return None
    try:
        return max(1.0, float(reset_at) - now_wall)
    except ValueError:
        return None


def _find_newest_artifact(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
    state: PollState,
) -> dict | None:
    query = urllib.parse.urlencode({"name": config.artifact_name, "per_page": 100})
    url = config.run_api_url(f"artifacts?{query}")
    payload = _http_get_json(opener, url, token)
    min_started = state.min_producer_started_at if config.run_attempt > 1 else None
    matches: list[dict] = []
    for item in payload.get("artifacts", []):
        if item.get("name") != config.artifact_name or item.get("expired"):
            continue
        if min_started is not None:
            created_at = _parse_iso8601(item.get("created_at"))
            if created_at is None or created_at < min_started:
                continue
        matches.append(item)
    if not matches:
        return None
    return max(matches, key=lambda item: int(item["id"]))


def _fetch_attempt_jobs(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
) -> list[dict]:
    jobs: list[dict] = []
    for page in range(1, MAX_JOB_PAGES + 1):
        query = urllib.parse.urlencode({"per_page": 100, "page": page})
        url = config.run_api_url(f"attempts/{config.run_attempt}/jobs?{query}")
        payload = _http_get_json(opener, url, token)
        page_jobs = payload.get("jobs", [])
        jobs.extend(page_jobs)
        if len(page_jobs) < 100:
            break
    return jobs


def _match_producer_jobs(jobs: list[dict], job_name: str) -> list[dict]:
    suffix = f" / {job_name}"
    return [job for job in jobs if job.get("name") == job_name or str(job.get("name", "")).endswith(suffix)]


def _update_min_producer_started_at(jobs: list[dict], config: WaitConfig, state: PollState) -> None:
    if config.run_attempt <= 1:
        return
    matched = _match_producer_jobs(jobs, config.job_name)
    started_times = [dt for job in matched if (dt := _parse_iso8601(job.get("started_at"))) is not None]
    if not started_times:
        return
    earliest = min(started_times)
    if state.min_producer_started_at is None or earliest < state.min_producer_started_at:
        state.min_producer_started_at = earliest


def _all_completed_success(matched: list[dict]) -> bool:
    return bool(matched) and all(
        job.get("status") == "completed" and job.get("conclusion") == "success" for job in matched
    )


def _check_producer_failures(matched: list[dict], config: WaitConfig) -> None:
    verb = "reached" if config.wait_for_step else "produced"
    for job in matched:
        if job.get("status") == "completed" and job.get("conclusion") in FAIL_CONCLUSIONS:
            raise WaitError(
                f"Producer job {job.get('name')!r} finished with conclusion {job.get('conclusion')!r}; "
                f"{config.target_description} will not be {verb}"
            )

    if matched and all(job.get("status") == "completed" and job.get("conclusion") == "skipped" for job in matched):
        raise WaitError(
            f"All matched producer jobs for {config.job_name!r} were skipped; "
            f"{config.target_description} will not be {verb}"
        )


def _evaluate_producer_jobs(jobs: list[dict], config: WaitConfig, state: PollState) -> None:
    matched = _match_producer_jobs(jobs, config.job_name)
    if not matched:
        state.grace_polls_used = 0
        return

    _check_producer_failures(matched, config)

    if not all(job.get("status") == "completed" for job in matched):
        state.grace_polls_used = 0
        return

    state.grace_polls_used += 1
    if state.grace_polls_used > MAX_GRACE_POLLS:
        raise WaitError(
            f"All matched producer jobs for {config.job_name!r} completed, "
            f"but artifact {config.artifact_name!r} was not found after {MAX_GRACE_POLLS} grace polls"
        )
    print(
        f"Matched producer jobs completed; waiting for artifact indexing "
        f"(grace poll {state.grace_polls_used}/{MAX_GRACE_POLLS})",
        flush=True,
    )


def _step_has_started_or_succeeded(step: object, target_name: str) -> bool:
    if not isinstance(step, dict) or step.get("name") != target_name:
        return False
    status = step.get("status")
    return status == "in_progress" or (status == "completed" and step.get("conclusion") == "success")


def _poll_step_once(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
    state: PollState,
    now_monotonic: float,
) -> bool:
    jobs = _fetch_attempt_jobs(opener, config, token)
    matched = _match_producer_jobs(jobs, config.job_name)
    if not matched:
        return False

    _check_producer_failures(matched, config)

    if _all_completed_success(matched):
        print(f"Producer job {config.job_name!r} already completed with success; releasing immediately", flush=True)
        return True

    reached = any(
        _step_has_started_or_succeeded(step, config.wait_for_step) for job in matched for step in job.get("steps") or []
    )
    if not reached:
        state.step_reached_at = None
        return False

    if state.step_reached_at is None:
        state.step_reached_at = now_monotonic
        if config.post_step_delay > 0:
            print(
                f"Producer job {config.job_name!r} reached step {config.wait_for_step!r}; "
                f"waiting up to {config.post_step_delay:.0f}s before release",
                flush=True,
            )
    return (now_monotonic - state.step_reached_at) >= config.post_step_delay


def _validate_zip_member_path(name: str, out_root: Path) -> Path:
    posix_path = PurePosixPath(name)
    win_path = PureWindowsPath(name)
    if not name or name.startswith(("/", "\\")) or posix_path.is_absolute() or win_path.is_absolute():
        raise WaitError(f"Refusing zip entry with absolute path: {name!r}")
    if win_path.drive:
        raise WaitError(f"Refusing zip entry with drive prefix: {name!r}")
    normalized = name.replace("\\", "/")
    if ".." in PurePosixPath(normalized).parts:
        raise WaitError(f"Refusing zip entry with parent traversal: {name!r}")

    dest = (out_root / normalized).resolve()
    if not dest.is_relative_to(out_root):
        raise WaitError(f"Refusing zip entry escaping output directory: {name!r}")
    return dest


def _validate_zip_entries(infos: list[zipfile.ZipInfo], stage_root: Path) -> list[tuple[zipfile.ZipInfo, Path]]:
    validated: list[tuple[zipfile.ZipInfo, Path]] = []
    file_count = 0
    for info in infos:
        dest = _validate_zip_member_path(info.filename, stage_root)
        if stat.S_ISLNK(info.external_attr >> 16):
            raise WaitError(f"Refusing symlink zip entry: {info.filename!r}")
        if not info.is_dir():
            if dest == stage_root:
                raise WaitError(f"Refusing zip entry targeting output root: {info.filename!r}")
            file_count += 1
        validated.append((info, dest))
    if file_count == 0:
        raise WaitError("Artifact archive contains 0 files")
    return validated


def _replace_directory(stage_dir: Path, out_dir: Path) -> None:
    if not out_dir.exists():
        os.rename(stage_dir, out_dir)
        return
    backup_dir = Path(tempfile.mkdtemp(dir=out_dir.parent, prefix=f".{out_dir.name}.bak-"))
    os.rmdir(backup_dir)
    os.rename(out_dir, backup_dir)
    try:
        os.rename(stage_dir, out_dir)
    except OSError:
        os.rename(backup_dir, out_dir)
        raise
    shutil.rmtree(backup_dir, ignore_errors=True)


def extract_zip_safely(data: bytes, out_dir: Path) -> int:
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    extracted = 0

    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        infos = zf.infolist()
        with tempfile.TemporaryDirectory(dir=out_dir.parent, prefix=f".{out_dir.name}.tmp-") as tmp_name:
            stage_dir = Path(tmp_name)
            validated = _validate_zip_entries(infos, stage_dir.resolve())
            for info, dest in validated:
                if info.is_dir():
                    dest.mkdir(parents=True, exist_ok=True)
                    continue
                dest.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(info, "r") as src, dest.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                extracted += 1
            _replace_directory(stage_dir, out_dir)

    return extracted


def _download_artifact(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
    artifact: dict,
) -> int:
    download_url = str(artifact.get("archive_download_url", ""))
    if not download_url:
        raise WaitError(f"Artifact {config.artifact_name!r} (id={artifact.get('id')}) has no archive_download_url")
    if not _is_same_origin(GITHUB_API_ORIGIN, download_url):
        raise WaitError(f"Refusing artifact download URL outside {GITHUB_API_ORIGIN}: {_redact_url(download_url)}")
    try:
        archive = _http_get_bytes(opener, download_url, _github_headers(token, "application/vnd.github+json"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise _TransientError(
                f"Artifact download returned 404 (may have been overwritten): {_redact_url(download_url)}"
            ) from exc
        raise
    assert config.out_dir is not None
    return extract_zip_safely(archive, config.out_dir)


def _poll_once(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
    state: PollState,
) -> int | None:
    jobs: list[dict] | None = None
    if config.run_attempt > 1 and state.min_producer_started_at is None:
        jobs = _fetch_attempt_jobs(opener, config, token)
        _update_min_producer_started_at(jobs, config, state)
        if state.min_producer_started_at is None:
            matched = _match_producer_jobs(jobs, config.job_name)
            if not _all_completed_success(matched):
                _evaluate_producer_jobs(jobs, config, state)
                return None

    artifact = _find_newest_artifact(opener, config, token, state)
    if artifact is not None:
        return _download_artifact(opener, config, token, artifact)

    state.artifact_misses += 1
    if jobs is None and state.artifact_misses % 2 == 1:
        jobs = _fetch_attempt_jobs(opener, config, token)
        _update_min_producer_started_at(jobs, config, state)
    if jobs is not None:
        _evaluate_producer_jobs(jobs, config, state)
    return None


def _handle_poll_error(exc: Exception, config: WaitConfig, state: PollState, now_wall: float) -> float | None:
    if not _is_transient_error(exc):
        if isinstance(exc, WaitError):
            raise exc
        raise WaitError(f"Request failed while waiting for {config.target_description}: {_format_error(exc)}") from exc
    state.consecutive_failures += 1
    msg = _format_error(exc)
    if state.consecutive_failures >= MAX_TRANSIENT_FAILURES:
        raise WaitError(f"Aborting after {state.consecutive_failures} consecutive transient failures: {msg}") from exc
    print(
        f"Transient error ({state.consecutive_failures}/{MAX_TRANSIENT_FAILURES}): {msg}; retrying",
        flush=True,
    )
    return _retry_delay_from_error(exc, now_wall)


def _sleep_or_timeout(
    deadline: float,
    delay: float,
    config: WaitConfig,
    monotonic_fn: Callable[[], float],
    sleep_fn: Callable[[float], None],
) -> None:
    remaining = deadline - monotonic_fn()
    if remaining <= 0:
        raise WaitError(
            f"Timed out after {config.timeout}s waiting for {config.target_description} "
            f"in {config.repo} run {config.run_id}"
        )
    sleep_fn(min(delay, remaining))


def _default_jitter() -> float:
    return random.uniform(JITTER_LOW, JITTER_HIGH)


def _run_poll_attempt(
    opener: urllib.request.OpenerDirector,
    config: WaitConfig,
    token: str,
    state: PollState,
    start: float,
    monotonic_fn: Callable[[], float],
) -> tuple[int, str] | None:
    if config.wait_for_step:
        if not _poll_step_once(opener, config, token, state, monotonic_fn()):
            return None
        elapsed = monotonic_fn() - start
        return (
            0,
            f"Release gate satisfied for step {config.wait_for_step!r} on {config.job_name!r} in {elapsed:.1f}s",
        )
    extracted = _poll_once(opener, config, token, state)
    if extracted is None:
        return None
    elapsed = monotonic_fn() - start
    return (
        extracted,
        f"Downloaded and extracted {extracted} file(s) from artifact "
        f"{config.artifact_name!r} into {config.out_dir} in {elapsed:.1f}s",
    )


def wait_for_artifact(
    config: WaitConfig,
    token: str,
    *,
    opener: urllib.request.OpenerDirector | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    time_fn: Callable[[], float] = time.time,
    jitter_fn: Callable[[], float] = _default_jitter,
) -> int:
    active_opener = opener if opener is not None else build_opener()
    start = monotonic_fn()
    deadline = start + config.timeout
    state = PollState()

    while True:
        retry_delay: float | None = None
        try:
            done = _run_poll_attempt(active_opener, config, token, state, start, monotonic_fn)
            state.consecutive_failures = 0
            if done is not None:
                result, message = done
                print(message, flush=True)
                return result
        except Exception as exc:
            retry_delay = _handle_poll_error(exc, config, state, time_fn())

        delay = retry_delay if retry_delay is not None else config.poll_interval * jitter_fn()
        if config.wait_for_step and state.step_reached_at is not None and state.consecutive_failures == 0:
            remaining_post_delay = max(0.0, config.post_step_delay - (monotonic_fn() - state.step_reached_at))
            delay = min(delay, remaining_post_delay)
        _sleep_or_timeout(deadline, delay, config, monotonic_fn, sleep_fn)


def parse_args(argv: list[str] | None = None) -> WaitConfig:
    parser = argparse.ArgumentParser(description="Poll for a GitHub Actions artifact and extract it safely.")
    parser.add_argument("--repo", required=True, help="GitHub repository in owner/name format")
    parser.add_argument("--run-id", required=True, help="GitHub Actions workflow run ID")
    parser.add_argument("--run-attempt", type=int, default=1, help="Workflow run attempt number (default: 1)")
    parser.add_argument("--artifact-name", default="", help="Exact artifact name to wait for")
    parser.add_argument("--job-name", required=True, help="Producer job name (matches exact or ' / <name>' suffix)")
    parser.add_argument("--out-dir", type=Path, default=None, help="Directory to extract artifact contents into")
    parser.add_argument("--timeout", type=int, default=3000, help="Maximum wait time in seconds (default: 3000)")
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=25.0,
        help="Seconds between polls (default: 25.0)",
    )
    parser.add_argument(
        "--wait-for-step",
        default="",
        help="Wait until a named step on --job-name starts or completes instead of downloading an artifact",
    )
    parser.add_argument(
        "--post-step-delay",
        type=float,
        default=0.0,
        help="Additional seconds to wait after --wait-for-step starts (released early if producer completes)",
    )
    args = parser.parse_args(argv)
    try:
        return WaitConfig(
            repo=args.repo,
            run_id=str(args.run_id),
            run_attempt=args.run_attempt,
            artifact_name=args.artifact_name,
            job_name=args.job_name,
            out_dir=args.out_dir,
            timeout=args.timeout,
            poll_interval=args.poll_interval,
            wait_for_step=args.wait_for_step,
            post_step_delay=args.post_step_delay,
        )
    except WaitError as exc:
        parser.error(str(exc))


def main(argv: list[str] | None = None) -> int:
    try:
        config = parse_args(argv)
        token = get_token()
        wait_for_artifact(config, token)
    except WaitError as exc:
        print(f"::error::{exc}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
