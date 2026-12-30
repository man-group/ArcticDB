"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().with_name("run_gtest_sharded.sh")
_SKIP_NON_POSIX = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("jq") is None,
    reason="Requires POSIX bash and jq",
)


def _write_fake_gtest_binary(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _run_sharded(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(_SCRIPT), *args],
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


@_SKIP_NON_POSIX
def test_run_gtest_sharded_sets_shard_env_and_validates_json(tmp_path):
    binary = _write_fake_gtest_binary(
        tmp_path / "fake_gtest",
        """
import json, os, pathlib, sys
shard = int(os.environ["GTEST_SHARD_INDEX"])
total = int(os.environ["GTEST_TOTAL_SHARDS"])
out_arg = next(a for a in sys.argv[1:] if a.startswith("--gtest_output=json:"))
out_path = pathlib.Path(out_arg.split("json:", 1)[1])
out_path.write_text(json.dumps({"tests": shard + 1, "failures": 0, "errors": 0}), encoding="utf-8")
print(f"shard={shard}/{total}")
# Simulate non-zero teardown exit on shard 1 after clean JSON flush (matches Py_Finalize/LSan).
sys.exit(1 if shard == 1 else 0)
""",
    )
    prefix = tmp_path / "gtest_out"
    proc = _run_sharded("--shards", "3", "--binary", str(binary), "--json-prefix", str(prefix))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "Total GTest tests across 3 shards: 6" in proc.stdout
    for idx in range(3):
        assert f"shard={idx}/3" in proc.stdout


@_SKIP_NON_POSIX
@pytest.mark.parametrize(
    ("json_payload", "expected_error"),
    [
        ('{"tests": 2, "failures": 1, "errors": 0}', "failed (tests=2, failures=1, errors=0"),
        ('{"tests": 0, "failures": 0, "errors": 0}', "No GTest tests were executed"),
        ('{"tests": -1, "failures": 0, "errors": 0}', "produced invalid JSON"),
        ("", "did not produce"),
    ],
)
def test_run_gtest_sharded_reports_json_failures_and_invalid_output(tmp_path, json_payload, expected_error):
    binary = _write_fake_gtest_binary(
        tmp_path / "fake_gtest_bad",
        f"""
import pathlib, sys
out_arg = next(a for a in sys.argv[1:] if a.startswith("--gtest_output=json:"))
out_path = pathlib.Path(out_arg.split("json:", 1)[1])
payload = {json_payload!r}
if payload:
    out_path.write_text(payload, encoding="utf-8")
""",
    )
    proc = _run_sharded("--shards", "2", "--binary", str(binary), "--json-prefix", str(tmp_path / "out"))
    assert proc.returncode == 1
    assert expected_error in proc.stdout


@_SKIP_NON_POSIX
def test_run_gtest_sharded_rejects_missing_binary_and_invalid_args(tmp_path):
    missing_arg = _run_sharded("--shards", "2")
    assert missing_arg.returncode == 2
    assert "Missing required --binary" in missing_arg.stderr

    bad_bin = _run_sharded("--shards", "2", "--binary", str(tmp_path / "nonexistent"))
    assert bad_bin.returncode == 1
    assert "not executable" in bad_bin.stderr
