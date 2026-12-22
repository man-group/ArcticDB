"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import io
import json
import stat
import sys
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from email.message import Message
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import wait_for_artifact as wfa


def _make_zip_bytes(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, content in entries.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _make_symlink_zip_bytes(link_name: str, target: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo(link_name)
        info.create_system = 3
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(info, target)
    return buf.getvalue()


def _json_response(payload: dict) -> io.BytesIO:
    return io.BytesIO(json.dumps(payload).encode("utf-8"))


def _http_error(
    url: str,
    code: int,
    msg: str = "error",
    headers: dict[str, str] | None = None,
) -> urllib.error.HTTPError:
    hdrs = Message()
    for key, value in (headers or {}).items():
        hdrs[key] = value
    return urllib.error.HTTPError(url, code, msg, hdrs, io.BytesIO(b""))


def _make_config(tmp_path: Path, **overrides) -> wfa.WaitConfig:
    defaults = {
        "repo": "man-group/ArcticDB",
        "run_id": "12345",
        "run_attempt": 1,
        "artifact_name": "asv-build",
        "job_name": "Build ASV",
        "out_dir": tmp_path / "out",
        "timeout": 120,
        "poll_interval": 10.0,
    }
    defaults.update(overrides)
    return wfa.WaitConfig(**defaults)


def _make_fake_clock(start: float = 0.0):
    state = {"now": start}
    sleeps: list[float] = []

    def monotonic() -> float:
        return state["now"]

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        state["now"] += seconds

    return monotonic, sleep, sleeps


def _make_opener(handler_fn):
    class _FakeOpener:
        def __init__(self):
            self.calls: list[urllib.request.Request] = []

        def open(self, req: urllib.request.Request, timeout: int = 60):
            self.calls.append(req)
            result = handler_fn(req)
            if isinstance(result, BaseException):
                raise result
            return result

    return _FakeOpener()


def _make_redirect_opener(handler_fn, redirect_target: str):
    """Run AuthStrippingRedirectHandler on the download URL redirect to verify header stripping."""
    redirect_handler = wfa.AuthStrippingRedirectHandler()

    class _FakeRedirectOpener:
        def __init__(self):
            self.calls: list[urllib.request.Request] = []
            self.redirected_req: urllib.request.Request | None = None

        def open(self, req: urllib.request.Request, timeout: int = 60):
            self.calls.append(req)
            if req.full_url.startswith("https://api.github.com/") and req.full_url.endswith("/zip"):
                new_req = redirect_handler.redirect_request(req, None, 302, "Found", {}, redirect_target)
                assert new_req is not None
                self.redirected_req = new_req
                return handler_fn(new_req)
            return handler_fn(req)

    return _FakeRedirectOpener()


def test_default_config_values(tmp_path: Path):
    cfg = wfa.WaitConfig(
        repo="man-group/ArcticDB",
        run_id="99",
        run_attempt=1,
        artifact_name="wheel",
        job_name="Build",
        out_dir=tmp_path / "out",
    )
    assert cfg.timeout == 3000
    assert cfg.poll_interval == 25.0


@pytest.mark.parametrize("bad_repo", ["noslash", "a/b/c", "../repo", "owner/..", "owner/", "/repo", "a b/c"])
def test_invalid_repo_rejected(tmp_path: Path, bad_repo: str):
    with pytest.raises(wfa.WaitError, match="Invalid repository"):
        _make_config(tmp_path, repo=bad_repo)


@pytest.mark.parametrize("bad_run_id", ["", "12a", "../1", "123?x=1", "²"])
def test_invalid_run_id_rejected(tmp_path: Path, bad_run_id: str):
    with pytest.raises(wfa.WaitError, match="Invalid run_id"):
        _make_config(tmp_path, run_id=bad_run_id)


def test_immediate_download_and_cross_host_redirect_strips_auth(tmp_path: Path):
    archive = _make_zip_bytes({"sub/hello.txt": b"world", "root.bin": b"\x01\x02"})
    redirect_url = "https://productionresultssa0.blob.core.windows.net/blob/asv.zip?sig=abc"

    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            assert req.get_header("Authorization") == "Bearer tok"
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 10,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": (
                                "https://api.github.com/repos/man-group/ArcticDB/actions/artifacts/10/zip"
                            ),
                        }
                    ]
                }
            )
        assert req.full_url == redirect_url
        assert req.get_header("Authorization") is None
        assert all(k.lower() != "authorization" for k in req.headers)
        assert all(k.lower() != "authorization" for k in req.unredirected_hdrs)
        return io.BytesIO(archive)

    opener = _make_redirect_opener(handler, redirect_url)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )

    assert count == 2
    assert sleeps == []
    assert (config.out_dir / "sub" / "hello.txt").read_bytes() == b"world"
    assert (config.out_dir / "root.bin").read_bytes() == b"\x01\x02"
    assert opener.redirected_req is not None
    assert opener.redirected_req.get_header("Authorization") is None


def test_same_origin_redirect_preserves_auth():
    redirect_handler = wfa.AuthStrippingRedirectHandler()
    req = urllib.request.Request(
        "https://api.github.com/repos/o/r/actions/artifacts/1/zip",
        headers={"Authorization": "Bearer secret", "Accept": "application/vnd.github+json"},
    )
    new_req = redirect_handler.redirect_request(
        req, None, 302, "Found", {}, "https://api.github.com/repos/o/r/actions/artifacts/2/zip"
    )
    assert new_req is not None
    assert new_req.get_header("Authorization") == "Bearer secret"


def test_non_api_github_download_url_rejected(tmp_path: Path):
    evil_url = "https://evil.example.com/repos/man-group/ArcticDB/actions/artifacts/10/zip?secret=tok"

    def handler(req: urllib.request.Request):
        return _json_response(
            {
                "artifacts": [
                    {
                        "id": 10,
                        "name": "asv-build",
                        "expired": False,
                        "archive_download_url": evil_url,
                    }
                ]
            }
        )

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="outside https://api.github.com") as exc_info:
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert "secret=tok" not in str(exc_info.value)
    assert len(opener.calls) == 1
    assert sleeps == []


def test_poll_then_hit_picks_newest_non_expired_and_polls_jobs_every_second_tick(tmp_path: Path):
    archive_new = _make_zip_bytes({"winner.txt": b"new"})
    calls = {"artifacts": 0, "jobs": 0}

    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            calls["artifacts"] += 1
            if calls["artifacts"] < 4:
                return _json_response({"artifacts": [{"id": 99, "name": "asv-build", "expired": True}]})
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 100,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/100",
                        },
                        {
                            "id": 250,
                            "name": "asv-build",
                            "expired": True,
                            "archive_download_url": "https://api.github.com/a/250",
                        },
                        {
                            "id": 150,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/150",
                        },
                        {
                            "id": 300,
                            "name": "other",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/300",
                        },
                    ]
                }
            )
        if "/jobs?" in req.full_url:
            calls["jobs"] += 1
            return _json_response({"jobs": [{"name": "Build ASV", "status": "in_progress", "conclusion": None}]})
        assert req.full_url == "https://api.github.com/a/150"
        return io.BytesIO(archive_new)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )

    assert count == 1
    assert calls["artifacts"] == 4
    # Jobs polled on miss ticks 1 and 3 only (skipped on tick 2).
    assert calls["jobs"] == 2
    assert sleeps == [10.0, 10.0, 10.0]
    assert (config.out_dir / "winner.txt").read_bytes() == b"new"


def test_sleep_jitter_is_applied(tmp_path: Path):
    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        return _json_response({"jobs": [{"name": "Build ASV", "status": "in_progress", "conclusion": None}]})

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, timeout=20, poll_interval=10.0)
    jitters = iter([0.8, 1.2, 1.0])

    with pytest.raises(wfa.WaitError, match="Timed out"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: next(jitters)
        )
    assert sleeps == [8.0, 12.0]


@pytest.mark.parametrize("bad_name", ["../escape.txt", "sub/../../escape.txt", "/etc/passwd", "C:\\Windows\\x"])
def test_zip_slip_rejected(tmp_path: Path, bad_name: str):
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    sentinel = out_dir / "keep.txt"
    sentinel.write_text("intact", encoding="utf-8")

    data = _make_zip_bytes({"good.txt": b"ok", bad_name: b"evil"})
    with pytest.raises(wfa.WaitError, match="Refusing zip entry"):
        wfa.extract_zip_safely(data, out_dir)
    assert not (tmp_path / "escape.txt").exists()
    assert not (out_dir / "good.txt").exists()
    assert sentinel.read_text(encoding="utf-8") == "intact"


@pytest.mark.parametrize("target", ["../../etc/passwd", "local_file.txt"])
def test_zip_symlink_rejected_without_reading_target(tmp_path: Path, target: str):
    data = _make_symlink_zip_bytes("bad_link", target)
    with pytest.raises(wfa.WaitError, match="symlink"):
        wfa.extract_zip_safely(data, tmp_path / "out")


def test_empty_zip_rejected(tmp_path: Path):
    data = _make_zip_bytes({})
    with pytest.raises(wfa.WaitError, match="0 files"):
        wfa.extract_zip_safely(data, tmp_path / "out")


@pytest.mark.parametrize(
    "producer_name,conclusion",
    [
        ("Build ASV", "failure"),
        ("Build ASV", "cancelled"),
        ("reusable / Build ASV", "timed_out"),
        ("outer / inner / Build ASV", "action_required"),
        ("Build ASV", "startup_failure"),
        ("Build ASV", "stale"),
    ],
)
def test_producer_job_failure_fails_fast(tmp_path: Path, producer_name: str, conclusion: str):
    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        return _json_response(
            {
                "jobs": [
                    {"name": "Unrelated", "status": "in_progress", "conclusion": None},
                    {"name": producer_name, "status": "completed", "conclusion": conclusion},
                ]
            }
        )

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match=conclusion):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert sleeps == []


def test_reusable_workflow_child_jobs_with_prefix_are_ignored(tmp_path: Path):
    archive = _make_zip_bytes({"ok.txt": b"done"})
    calls = {"artifacts": 0}

    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            calls["artifacts"] += 1
            if calls["artifacts"] == 1:
                return _json_response({"artifacts": []})
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 7,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/7",
                        }
                    ]
                }
            )
        if "/jobs?" in req.full_url:
            return _json_response(
                {
                    "jobs": [
                        {"name": "Build ASV / start", "status": "completed", "conclusion": "failure"},
                        {"name": "Build ASV / stop", "status": "completed", "conclusion": "success"},
                        {"name": "Build ASV / other", "status": "completed", "conclusion": "skipped"},
                        {"name": "ci / Build ASV", "status": "in_progress", "conclusion": None},
                    ]
                }
            )
        return io.BytesIO(archive)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )
    assert count == 1
    assert sleeps == [10.0]


def test_producer_job_all_skipped_fails_fast(tmp_path: Path):
    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        return _json_response(
            {
                "jobs": [
                    {"name": "ci / Build ASV", "status": "completed", "conclusion": "skipped"},
                    {"name": "nightly / Build ASV", "status": "completed", "conclusion": "skipped"},
                ]
            }
        )

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="skipped"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert sleeps == []


def test_all_success_missing_artifact_exhausts_grace_polls(tmp_path: Path):
    job_polls = 0

    def handler(req: urllib.request.Request):
        nonlocal job_polls
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        job_polls += 1
        return _json_response(
            {
                "jobs": [
                    {"name": "ci / Build ASV", "status": "completed", "conclusion": "success"},
                    {"name": "nightly / Build ASV", "status": "completed", "conclusion": "skipped"},
                ]
            }
        )

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="3 grace polls"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert job_polls == 4
    assert len(sleeps) == 6


@pytest.mark.parametrize("stale_created_at", ["2026-12-21T09:55:00Z", None])
def test_attempt2_ignores_stale_artifact_from_attempt1(tmp_path: Path, stale_created_at: str | None):
    archive_new = _make_zip_bytes({"fresh.txt": b"attempt2"})
    artifact_calls = 0

    def handler(req: urllib.request.Request):
        nonlocal artifact_calls
        if "/jobs?" in req.full_url:
            return _json_response(
                {
                    "jobs": [
                        {
                            "name": "Build ASV",
                            "status": "in_progress",
                            "conclusion": None,
                            "started_at": "2026-12-21T10:05:00Z",
                        }
                    ]
                }
            )
        if "/artifacts?" in req.full_url:
            artifact_calls += 1
            stale_artifact = {
                "id": 100,
                "name": "asv-build",
                "expired": False,
                "archive_download_url": "https://api.github.com/a/100",
            }
            if stale_created_at is not None:
                stale_artifact["created_at"] = stale_created_at
            artifacts = [stale_artifact]
            if artifact_calls >= 2:
                artifacts.append(
                    {
                        "id": 101,
                        "name": "asv-build",
                        "expired": False,
                        "created_at": "2026-12-21T10:12:00Z",
                        "archive_download_url": "https://api.github.com/a/101",
                    }
                )
            return _json_response({"artifacts": artifacts})
        assert req.full_url == "https://api.github.com/a/101"
        return io.BytesIO(archive_new)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, run_attempt=2)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )
    assert count == 1
    assert artifact_calls == 2
    assert sleeps == [10.0]
    assert (config.out_dir / "fresh.txt").read_bytes() == b"attempt2"


def test_attempt2_waits_for_queued_producer_before_checking_artifacts(tmp_path: Path):
    archive_new = _make_zip_bytes({"fresh.txt": b"attempt2"})
    job_calls = 0
    artifact_calls = 0

    def handler(req: urllib.request.Request):
        nonlocal job_calls, artifact_calls
        if "/jobs?" in req.full_url:
            job_calls += 1
            if job_calls == 1:
                return _json_response(
                    {
                        "jobs": [
                            {
                                "name": "Build ASV",
                                "status": "queued",
                                "conclusion": None,
                                "started_at": None,
                            }
                        ]
                    }
                )
            return _json_response(
                {
                    "jobs": [
                        {
                            "name": "Build ASV",
                            "status": "in_progress",
                            "conclusion": None,
                            "started_at": "2026-12-21T10:05:00Z",
                        }
                    ]
                }
            )
        if "/artifacts?" in req.full_url:
            artifact_calls += 1
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 100,
                            "name": "asv-build",
                            "expired": False,
                            "created_at": "2026-12-21T09:55:00Z",
                            "archive_download_url": "https://api.github.com/a/100",
                        },
                        {
                            "id": 101,
                            "name": "asv-build",
                            "expired": False,
                            "created_at": "2026-12-21T10:12:00Z",
                            "archive_download_url": "https://api.github.com/a/101",
                        },
                    ]
                }
            )
        assert req.full_url == "https://api.github.com/a/101"
        return io.BytesIO(archive_new)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, run_attempt=2)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )
    assert count == 1
    assert job_calls == 2
    assert artifact_calls == 1
    assert sleeps == [10.0]
    assert (config.out_dir / "fresh.txt").read_bytes() == b"attempt2"


def test_transient_503_retry_recovers(tmp_path: Path):
    archive = _make_zip_bytes({"ok.txt": b"recovered"})
    attempts = 0

    def handler(req: urllib.request.Request):
        nonlocal attempts
        if "/artifacts?" in req.full_url:
            attempts += 1
            if attempts <= 4:
                return _http_error(req.full_url, 503, "Service Unavailable")
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 42,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/42",
                        }
                    ]
                }
            )
        return io.BytesIO(archive)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )

    assert count == 1
    assert attempts == 5
    assert sleeps == [10.0, 10.0, 10.0, 10.0]
    assert (config.out_dir / "ok.txt").read_bytes() == b"recovered"


def test_rate_limit_403_retries_and_honors_retry_after_and_reset(tmp_path: Path):
    archive = _make_zip_bytes({"ok.txt": b"ratelimit"})
    attempts = 0

    def handler(req: urllib.request.Request):
        nonlocal attempts
        if "/artifacts?" in req.full_url:
            attempts += 1
            if attempts == 1:
                return _http_error(
                    req.full_url,
                    403,
                    "rate limit exceeded",
                    headers={"X-RateLimit-Remaining": "0", "Retry-After": "17"},
                )
            if attempts == 2:
                return _http_error(
                    req.full_url,
                    403,
                    "rate limit exceeded",
                    headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1040"},
                )
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 55,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/55",
                        }
                    ]
                }
            )
        return io.BytesIO(archive)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, timeout=120)

    count = wfa.wait_for_artifact(
        config,
        "tok",
        opener=opener,
        sleep_fn=sleep,
        monotonic_fn=monotonic,
        time_fn=lambda: 1000.0,
        jitter_fn=lambda: 1.0,
    )
    assert count == 1
    assert attempts == 3
    assert sleeps == [17.0, 40.0]


def test_secondary_rate_limit_403_retries_and_clamps_delay(tmp_path: Path):
    archive = _make_zip_bytes({"ok.txt": b"secondary"})
    attempts = 0

    def handler(req: urllib.request.Request):
        nonlocal attempts
        if "/artifacts?" in req.full_url:
            attempts += 1
            if attempts == 1:
                return _http_error(
                    req.full_url,
                    403,
                    "secondary rate limit",
                    headers={"X-RateLimit-Remaining": "500", "Retry-After": "12"},
                )
            if attempts == 2:
                return _http_error(
                    req.full_url,
                    403,
                    "secondary rate limit",
                    headers={"X-RateLimit-Remaining": "500", "Retry-After": "0"},
                )
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 56,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/56",
                        }
                    ]
                }
            )
        return io.BytesIO(archive)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, timeout=120)

    count = wfa.wait_for_artifact(
        config,
        "tok",
        opener=opener,
        sleep_fn=sleep,
        monotonic_fn=monotonic,
        time_fn=lambda: 1000.0,
        jitter_fn=lambda: 1.0,
    )
    assert count == 1
    assert attempts == 3
    assert sleeps == [12.0, 1.0]


def test_non_rate_limit_403_fails_immediately(tmp_path: Path):
    def handler(req: urllib.request.Request):
        return _http_error(req.full_url, 403, "Forbidden", headers={"X-RateLimit-Remaining": "42"})

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="403"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert sleeps == []


def test_mid_download_errors_retry_and_recover(tmp_path: Path):
    archive = _make_zip_bytes({"wheel.whl": b"bytes"})
    download_calls = 0

    def handler(req: urllib.request.Request):
        nonlocal download_calls
        if "/artifacts?" in req.full_url:
            return _json_response(
                {
                    "artifacts": [
                        {
                            "id": 88,
                            "name": "asv-build",
                            "expired": False,
                            "archive_download_url": "https://api.github.com/a/88?sig=secret",
                        }
                    ]
                }
            )
        download_calls += 1
        if download_calls == 1:
            return ConnectionResetError("connection reset by peer")
        if download_calls == 2:
            return io.BytesIO(b"not a valid zip")
        if download_calls == 3:
            return _http_error(req.full_url, 404, "Not Found")
        return io.BytesIO(archive)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    count = wfa.wait_for_artifact(
        config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
    )
    assert count == 1
    assert download_calls == 4
    assert sleeps == [10.0, 10.0, 10.0]
    assert (config.out_dir / "wheel.whl").read_bytes() == b"bytes"


def test_transient_failures_abort_at_limit(tmp_path: Path):
    def handler(req: urllib.request.Request):
        return _http_error(req.full_url, 429, "Too Many Requests")

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="5 consecutive transient failures"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert len(sleeps) == 4


def test_non_transient_404_fails_immediately(tmp_path: Path):
    def handler(req: urllib.request.Request):
        return _http_error(req.full_url, 404, "Not Found")

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="404"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert sleeps == []


def test_job_pagination_matches_second_page(tmp_path: Path):
    requested_pages: list[str] = []

    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        page = urllib.parse.parse_qs(urllib.parse.urlsplit(req.full_url).query)["page"][0]
        requested_pages.append(page)
        if page == "1":
            return _json_response(
                {"jobs": [{"name": f"other-{i}", "status": "completed", "conclusion": "success"} for i in range(100)]}
            )
        return _json_response({"jobs": [{"name": "Build ASV", "status": "completed", "conclusion": "failure"}]})

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path)

    with pytest.raises(wfa.WaitError, match="failure"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert requested_pages == ["1", "2"]
    assert sleeps == []


def test_timeout(tmp_path: Path):
    def handler(req: urllib.request.Request):
        if "/artifacts?" in req.full_url:
            return _json_response({"artifacts": []})
        return _json_response({"jobs": [{"name": "Build ASV", "status": "in_progress", "conclusion": None}]})

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    config = _make_config(tmp_path, timeout=25, poll_interval=10.0)

    with pytest.raises(wfa.WaitError, match="Timed out after 25s"):
        wfa.wait_for_artifact(
            config, "tok", opener=opener, sleep_fn=sleep, monotonic_fn=monotonic, jitter_fn=lambda: 1.0
        )
    assert sleeps == [10.0, 10.0, 5.0]


def test_missing_token_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]):
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)

    rc = wfa.main(
        [
            "--repo",
            "man-group/ArcticDB",
            "--run-id",
            "123",
            "--artifact-name",
            "asv-build",
            "--job-name",
            "Build ASV",
            "--out-dir",
            str(tmp_path / "out"),
        ]
    )

    assert rc == 1
    assert "::error::Missing GitHub token" in capsys.readouterr().out


def _make_step_config(**overrides) -> wfa.WaitConfig:
    defaults = {
        "repo": "man-group/ArcticDB",
        "run_id": "12345",
        "run_attempt": 1,
        "artifact_name": "",
        "job_name": "Build ASV",
        "out_dir": None,
        "timeout": 120,
        "poll_interval": 10.0,
        "wait_for_step": "Build wheel",
        "post_step_delay": 0.0,
    }
    defaults.update(overrides)
    return wfa.WaitConfig(**defaults)


def _step_job_payload(
    *,
    name: str = "Build ASV",
    status: str = "in_progress",
    conclusion: str | None = None,
    steps: list[dict] | None = None,
) -> dict:
    return {"jobs": [{"name": name, "status": status, "conclusion": conclusion, "steps": steps or []}]}


def _run_step_wait(responses: list[dict | BaseException], **cfg_overrides) -> list[float]:
    queue = iter(responses)

    def handler(req: urllib.request.Request):
        assert "/jobs?" in req.full_url
        item = next(queue)
        return item if isinstance(item, BaseException) else _json_response(item)

    opener = _make_opener(handler)
    monotonic, sleep, sleeps = _make_fake_clock()
    rc = wfa.wait_for_artifact(
        _make_step_config(**cfg_overrides),
        "tok",
        opener=opener,
        sleep_fn=sleep,
        monotonic_fn=monotonic,
        jitter_fn=lambda: 1.0,
    )
    assert rc == 0
    return sleeps


def test_wait_for_step_releases_once_target_step_starts():
    responses = [
        {"jobs": []},
        _step_job_payload(
            name="Build wheel / Build ASV",
            steps=[{"name": "Restore vcpkg", "status": "queued", "conclusion": None}],
        ),
        _step_job_payload(
            name="Build wheel / Build ASV",
            steps=[{"name": "Restore vcpkg", "status": "in_progress", "conclusion": None}],
        ),
    ]
    assert _run_step_wait(responses, wait_for_step="Restore vcpkg") == [10.0, 10.0]


@pytest.mark.parametrize("bad_conclusion", ["skipped", "failure"])
def test_wait_for_step_ignores_unsuccessful_completed_step_on_in_progress_job(bad_conclusion: str):
    responses = [
        _step_job_payload(steps=[{"name": "Restore vcpkg", "status": "completed", "conclusion": bad_conclusion}]),
        _step_job_payload(status="completed", conclusion="failure"),
    ]
    with pytest.raises(wfa.WaitError, match="will not be reached"):
        _run_step_wait(responses, wait_for_step="Restore vcpkg")


def test_wait_for_step_resets_timer_if_step_fails_during_post_delay():
    responses = [
        _step_job_payload(steps=[{"name": "Build wheel", "status": "in_progress"}]),
        _step_job_payload(steps=[{"name": "Build wheel", "status": "completed", "conclusion": "failure"}]),
        _step_job_payload(status="completed", conclusion="failure"),
    ]
    queue = iter(responses)
    opener = _make_opener(lambda req: _json_response(next(queue)))
    monotonic, sleep, sleeps = _make_fake_clock()
    with pytest.raises(wfa.WaitError, match="will not be reached"):
        wfa.wait_for_artifact(
            _make_step_config(post_step_delay=5.0, poll_interval=10.0),
            "tok",
            opener=opener,
            sleep_fn=sleep,
            monotonic_fn=monotonic,
            jitter_fn=lambda: 1.0,
        )
    assert sleeps == [5.0, 10.0]


def test_wait_for_step_honors_post_step_delay_and_clamps_last_sleep():
    running = _step_job_payload(steps=[{"name": "Build wheel", "status": "in_progress"}])
    assert _run_step_wait([running, running, running, running], post_step_delay=25.0) == [10.0, 10.0, 5.0]


def test_wait_for_step_transient_error_after_post_delay_does_not_spin_zero():
    running = _step_job_payload(steps=[{"name": "Build wheel", "status": "in_progress"}])
    transient = _http_error("https://api.github.com/repos/man-group/ArcticDB/actions/runs/12345/attempts/1/jobs", 503)
    sleeps = _run_step_wait([running, transient, running], post_step_delay=5.0)
    assert sleeps == [5.0, 10.0]


def test_wait_for_step_releases_early_if_producer_completes_during_post_delay():
    responses = [
        _step_job_payload(steps=[{"name": "Build wheel", "status": "in_progress"}]),
        _step_job_payload(
            status="completed",
            conclusion="success",
            steps=[{"name": "Build wheel", "status": "completed", "conclusion": "success"}],
        ),
    ]
    assert _run_step_wait(responses, post_step_delay=60.0) == [10.0]


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "timed_out", "skipped"])
def test_wait_for_step_fails_fast_on_producer_failure_or_skip(conclusion: str):
    with pytest.raises(wfa.WaitError, match="will not be reached"):
        _run_step_wait([_step_job_payload(status="completed", conclusion=conclusion)])


def test_wait_for_step_validation_and_cli_parsing(tmp_path: Path):
    cfg = wfa.parse_args(
        [
            "--repo",
            "man-group/ArcticDB",
            "--run-id",
            "999",
            "--job-name",
            "Build ASV",
            "--wait-for-step",
            "Build wheel",
            "--post-step-delay",
            "30",
            "--poll-interval",
            "10",
        ]
    )
    assert (cfg.wait_for_step, cfg.post_step_delay, cfg.out_dir, cfg.artifact_name) == ("Build wheel", 30.0, None, "")

    with pytest.raises(wfa.WaitError, match="post_step_delay requires wait_for_step"):
        _make_config(tmp_path, post_step_delay=5.0)
    with pytest.raises(wfa.WaitError, match="out_dir is required"):
        _make_config(tmp_path, out_dir=None)
    with pytest.raises(wfa.WaitError, match="artifact_name is required"):
        _make_config(tmp_path, artifact_name="")
    for bad_val in (float("nan"), float("inf"), -1.0):
        with pytest.raises(wfa.WaitError, match="post_step_delay"):
            _make_step_config(post_step_delay=bad_val)
        with pytest.raises(wfa.WaitError, match="poll_interval"):
            _make_config(tmp_path, poll_interval=bad_val)
