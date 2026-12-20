"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import json
import zipfile
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from click.testing import CliRunner

import process_pytest_artifacts as ppa


def _pages(*pages):
    """Stand in for `gh api --paginate`, which concatenates one JSON object per page."""
    return SimpleNamespace(stdout="".join(json.dumps({"artifacts": page}) for page in pages), stderr="")


def _valid_run_payload(**overrides):
    payload = {
        "id": 12345,
        "head_branch": "master",
        "head_sha": "deadbeef" * 5,
        "head_commit": {"id": "deadbeef" * 5},
        "head_repository": {"full_name": "man-group/ArcticDB"},
        "path": ".github/workflows/build.yml",
        "run_started_at": "2026-12-19T13:05:47Z",
        "created_at": "2026-12-19T13:00:00Z",
        "status": "completed",
        "conclusion": "success",
        "artifacts_url": "https://api.github.com/repos/man-group/ArcticDB/actions/runs/12345/artifacts",
    }
    payload.update(overrides)
    return payload


def test_artifacts_are_deduplicated_across_pages():
    # The listing is paginated by offset and the run is still uploading while we walk it, so an artifact on a page
    # boundary comes back on both pages. Downloading it twice raced on one directory and failed the whole job.
    page_1 = [{"id": 3, "name": "pytest-c"}, {"id": 2, "name": "pytest-b"}]
    page_2 = [{"id": 2, "name": "pytest-b"}, {"id": 1, "name": "pytest-a"}]

    with mock.patch.object(ppa.subprocess, "run", return_value=_pages(page_1, page_2)):
        artifacts = ppa.get_artifacts_for_run("/repos/o/r/actions/runs/1/artifacts")

    assert [a["id"] for a in artifacts] == [3, 2, 1]


def test_all_pages_are_returned():
    with mock.patch.object(
        ppa.subprocess, "run", return_value=_pages([{"id": 2, "name": "b"}], [{"id": 1, "name": "a"}])
    ):
        artifacts = ppa.get_artifacts_for_run("/repos/o/r/actions/runs/1/artifacts")

    assert [a["id"] for a in artifacts] == [2, 1]


@pytest.mark.parametrize(
    ("artifact_name", "expected"),
    [
        ("pytest-linux-cp311-integration-DefaultCache", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-DefaultCache-shard1", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-DefaultCache-shard2", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-DefaultCache-shard3", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-DefaultCache-shard4", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-NoCache-shard2", ("3.11", "integration", "NoCache")),
        ("pytest-linux-cp311-integration-NoCache-shard4", ("3.11", "integration", "NoCache")),
        ("pytest-linux-cp311-integration-DefaultCache-Serial-shard1", ("3.11", "integration", "DefaultCache")),
        ("pytest-linux-cp311-integration-compat311-DefaultCache-shard1", ("3.11", "integration", "compat311")),
        ("pytest-linux-cp314-integration-inferstr-DefaultCache-shard2", ("3.14", "integration", "inferstr")),
        ("pytest-windows-cp311-integration-DefaultCache-shard4", ("3.11", "integration", "DefaultCache")),
        ("pytest-windows-cp311-unit-DefaultCache-shard1", ("3.11", "unit", "DefaultCache")),
        ("pytest-windows-cp311-unit-DefaultCache-shard2", ("3.11", "unit", "DefaultCache")),
        ("pytest-windows-cp314-unit-DefaultCache-shard3", ("3.14", "unit", "DefaultCache")),
        (
            "pytest-windows-cp314-{hypothesis,nonreg,scripts,sanitizers,enduser}-DefaultCache-shard1",
            ("3.14", "{hypothesis,nonreg,scripts,sanitizers,enduser}", "DefaultCache"),
        ),
        (
            "pytest-windows-cp314-{hypothesis,nonreg,scripts,sanitizers,enduser}-DefaultCache-shard2",
            ("3.14", "{hypothesis,nonreg,scripts,sanitizers,enduser}", "DefaultCache"),
        ),
        ("pytest-linux-cp311-unit-DefaultCache-shard1", ("3.11", "unit", "DefaultCache")),
        ("pytest-linux-cp311-unit-DefaultCache-shard2", ("3.11", "unit", "DefaultCache")),
        ("pytest-linux-cp311-unit-NoCache-shard1", ("3.11", "unit", "NoCache")),
        ("pytest-linux-cp311-unit-DefaultCache-Serial-shard2", ("3.11", "unit", "DefaultCache")),
        ("pytest-linux-cp311-unit-compat311-DefaultCache-shard1", ("3.11", "unit", "compat311")),
        ("pytest-linux-cp314-unit-inferstr-DefaultCache-shard2", ("3.14", "unit", "inferstr")),
        ("pytest-windows-cp311-stress-DefaultCache-shard1", ("3.11", "stress", "DefaultCache")),
        (
            "pytest-macos-cp39-{hypothesis,nonreg,scripts,sanitizers,enduser}-DefaultCache",
            ("3.9", "{hypothesis,nonreg,scripts,sanitizers,enduser}", "DefaultCache"),
        ),
        ("conda_pytest-linux_64-cp313-integration", ("conda-3.13", "integration", "DefaultCache")),
        ("conda_pytest-linux_64-cp313-integration-shard1", ("conda-3.13", "integration", "DefaultCache")),
        ("conda_pytest-win_64-cp313-integration-shard3", ("conda-3.13", "integration", "DefaultCache")),
        ("conda_pytest-osx_arm64-cp313-integration-shard4", ("conda-3.13", "integration", "DefaultCache")),
        ("conda_pytest-osx_arm64-cp313-stress-shard2", ("conda-3.13", "stress", "DefaultCache")),
        ("conda_pytest-win_64-cp312-unit", ("conda-3.12", "unit", "DefaultCache")),
    ],
)
def test_parse_artifact_info_from_path_handles_sharded_and_unsharded(tmp_path, artifact_name, expected):
    run_id = 50490936084
    xml_path = tmp_path / str(run_id) / f"run_{run_id}_{artifact_name}" / "extracted" / "pytest.xml"
    assert ppa.parse_artifact_info_from_path(xml_path, run_id) == expected


@pytest.mark.parametrize(
    ("workflow_path", "conclusion"),
    [
        (".github/workflows/build.yml", "success"),
        (".github/workflows/build_with_conda.yml", "failure"),
        (".github/workflows/build.yml", "timed_out"),
    ],
)
def test_fetch_run_by_id_parses_metadata_and_handles_missing_head_commit(workflow_path, conclusion):
    payload = _valid_run_payload(
        head_branch=None,
        head_commit=None,
        path=workflow_path,
        conclusion=conclusion,
    )
    fake_proc = SimpleNamespace(stdout=json.dumps(payload), stderr="")
    with mock.patch.object(ppa.subprocess, "run", return_value=fake_proc) as run_mock:
        run = ppa.fetch_run_by_id("12345", repo="man-group/ArcticDB")

    assert run.run_id == 12345
    assert run.branch == "unknown"
    assert run.commit_hash == "deadbeef" * 5
    assert run.artifacts_url == payload["artifacts_url"]
    assert "/repos/man-group/ArcticDB/actions/runs/12345" in run_mock.call_args[0][0]


def test_fetch_run_by_id_falls_back_to_created_at_when_run_started_at_is_none():
    payload = _valid_run_payload(run_started_at=None, created_at="2026-12-19T12:34:56Z")
    fake_proc = SimpleNamespace(stdout=json.dumps(payload), stderr="")
    with mock.patch.object(ppa.subprocess, "run", return_value=fake_proc):
        run = ppa.fetch_run_by_id("12345", repo="man-group/ArcticDB")

    assert run.timestamp == pd.to_datetime("2026-12-19T12:34:56Z")


@pytest.mark.parametrize("bad_run_id", ["", "abc", "123/../../foo", "123; rm -rf /", "²", "12²", "١٢٣"])
def test_fetch_run_by_id_rejects_non_numeric_run_id(bad_run_id):
    with pytest.raises(ValueError, match="Invalid GitHub Actions run ID"):
        ppa.fetch_run_by_id(bad_run_id)


@pytest.mark.parametrize("head_repository", [{"full_name": "external-fork/ArcticDB"}, None, {}])
def test_fetch_run_by_id_rejects_fork_or_deleted_head_repository(head_repository):
    payload = _valid_run_payload(head_repository=head_repository)
    fake_proc = SimpleNamespace(stdout=json.dumps(payload), stderr="")
    with mock.patch.object(ppa.subprocess, "run", return_value=fake_proc):
        with pytest.raises(ValueError, match="head_repository"):
            ppa.fetch_run_by_id("12345", repo="man-group/ArcticDB")


@pytest.mark.parametrize("workflow_path", [".github/workflows/other.yml", None, ""])
def test_fetch_run_by_id_rejects_disallowed_workflow_path(workflow_path):
    payload = _valid_run_payload(path=workflow_path)
    fake_proc = SimpleNamespace(stdout=json.dumps(payload), stderr="")
    with mock.patch.object(ppa.subprocess, "run", return_value=fake_proc):
        with pytest.raises(ValueError, match="workflow path"):
            ppa.fetch_run_by_id("12345", repo="man-group/ArcticDB")


@pytest.mark.parametrize(
    ("status", "conclusion"),
    [
        ("in_progress", None),
        ("queued", None),
        ("completed", "cancelled"),
        ("completed", "skipped"),
        ("completed", None),
    ],
)
def test_fetch_run_by_id_rejects_incomplete_or_non_publishable_runs(status, conclusion):
    payload = _valid_run_payload(status=status, conclusion=conclusion)
    fake_proc = SimpleNamespace(stdout=json.dumps(payload), stderr="")
    with mock.patch.object(ppa.subprocess, "run", return_value=fake_proc):
        with pytest.raises(ValueError, match="expected completed"):
            ppa.fetch_run_by_id("12345", repo="man-group/ArcticDB")


def test_download_artifact_skips_expired_artifact(tmp_path):
    run = ppa.Run(_valid_run_payload())
    artifact = {"id": 42, "name": "pytest-linux-cp311-unit-DefaultCache", "expired": True}
    with mock.patch.object(ppa.subprocess, "run") as run_mock:
        result = ppa.download_artifact(run, artifact, tmp_path)

    assert result is None
    run_mock.assert_not_called()


@pytest.mark.parametrize("bad_name", ["../pytest-evil", "pytest/sub", r"pytest\sub", "pytest..evil"])
def test_download_artifact_rejects_unsafe_artifact_name(tmp_path, bad_name):
    run = ppa.Run(_valid_run_payload())
    artifact = {"id": 42, "name": bad_name, "expired": False}
    with pytest.raises(ValueError, match="Invalid artifact name"):
        ppa.download_artifact(run, artifact, tmp_path)


def test_extract_zip_allows_pytest_double_dot_and_skips_disallowed_suffixes(tmp_path):
    zip_path = tmp_path / "artifact.zip"
    extract_dir = tmp_path / "extracted"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("pytest..xml", "<testsuites/>")
        zf.writestr("pytest-logger..log", "log line")
        zf.writestr("notes.txt", "ok")
        zf.writestr("unexpected.sh", "#!/bin/sh\necho nope\n")

    assert ppa.extract_zip(zip_path, extract_dir) is True
    assert not zip_path.exists()
    assert (extract_dir / "pytest..xml").read_text() == "<testsuites/>"
    assert (extract_dir / "pytest-logger..log").read_text() == "log line"
    assert (extract_dir / "notes.txt").read_text() == "ok"
    assert not (extract_dir / "unexpected.sh").exists()


def test_extract_zip_rejects_zip_bomb_size_cap(tmp_path):
    zip_path = tmp_path / "bomb.zip"
    extract_dir = tmp_path / "extracted"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("pytest.xml", "x" * 2048)

    with pytest.raises(ValueError, match="uncompressed size"):
        ppa.extract_zip(zip_path, extract_dir, max_total_size=1024)
    assert not extract_dir.exists()


def test_extract_zip_rejects_file_count_cap(tmp_path):
    zip_path = tmp_path / "many.zip"
    extract_dir = tmp_path / "extracted"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for i in range(4):
            zf.writestr(f"pytest_{i}.xml", "<testsuites/>")

    with pytest.raises(ValueError, match="entries, exceeding limit"):
        ppa.extract_zip(zip_path, extract_dir, max_files=3)
    assert not extract_dir.exists()


@pytest.mark.parametrize("member_name", ["../evil.xml", "sub/../../evil.xml", "/etc/evil.xml", "C:/evil.xml"])
def test_extract_zip_rejects_path_traversal_and_absolute_paths(tmp_path, member_name):
    zip_path = tmp_path / "slip.zip"
    extract_dir = tmp_path / "extracted"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(member_name, "<testsuites/>")

    with pytest.raises(ValueError, match="Unsafe zip member path"):
        ppa.extract_zip(zip_path, extract_dir)
    assert not extract_dir.exists()


def test_main_run_id_skips_cleanly_when_no_pytest_xmls_exist(tmp_path):
    run_obj = ppa.Run(_valid_run_payload(id=99999, head_branch="docs/readme-update"))
    download_dir = tmp_path / "dl"
    download_dir.mkdir()
    # Non-pytest XML should not fool the empty-XML skip predicate into calling unify_xml_for_run.
    (download_dir / "other.xml").write_text("<root/>")

    runner = CliRunner()
    with (
        mock.patch.object(ppa, "fetch_run_by_id", return_value=run_obj),
        mock.patch.object(ppa, "process_workflow_run", return_value={"99999": []}),
        mock.patch.object(ppa, "save_csv_files_to_lib") as save_mock,
    ):
        result = runner.invoke(ppa.main, ["--run-id", "99999", "--download-dir", str(download_dir)])

    assert result.exit_code == 0, result.output
    assert "skipping publish" in result.output
    save_mock.assert_not_called()
    assert not download_dir.exists()
