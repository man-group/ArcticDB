"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import json
import math
import os
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pandas as pd
import pytest
from arcticdb import Arctic

import summarize_asv_run as sar
import transform_asv_results as tar

BUILD_TOOLING_DIR = Path(__file__).resolve().parent
TRANSFORM_SCRIPT = BUILD_TOOLING_DIR / "transform_asv_results.py"
SUMMARIZE_SCRIPT = BUILD_TOOLING_DIR / "summarize_asv_run.py"

COMMIT_A = "abcdef0123456789abcdef0123456789abcdef01"
COMMIT_B = "1234567890abcdef1234567890abcdef12345678"
SHORT_A = COMMIT_A[:8]
SHORT_B = COMMIT_B[:8]


def _make_asv_result(
    commit_hash: str = COMMIT_A,
    machine: str = "host-1",
    env_name: str = "env-1",
    python_ver: str = "3.11",
    results: dict | None = None,
    durations: dict | None = None,
    date_ms: int = 1765845676840,
) -> dict:
    return {
        "commit_hash": commit_hash,
        "env_name": env_name,
        "date": date_ms,
        "params": {"arch": "x86_64", "machine": machine, "python": python_ver},
        "python": python_ver,
        "requirements": {"numpy": "1.26"},
        "env_vars": {},
        "result_columns": [
            "result",
            "params",
            "version",
            "started_at",
            "duration",
        ],
        "durations": {} if durations is None else durations,
        "version": 2,
        "results": {} if results is None else results,
    }


def _write_worker_artifact(
    artifacts: Path,
    worker: str,
    results: dict | None,
    *,
    commit_hash: str = COMMIT_A,
    machine: str = "host-1",
    env_name: str = "env-1",
    python_ver: str = "3.11",
    durations: dict | None = None,
    prefix: str = "",
    flat: bool = False,
) -> Path:
    short = commit_hash[:8]
    name = f"{prefix}{worker}-{short}"
    target = artifacts / f"{name}.json" if flat else artifacts / name / f"{name}.json"
    payload = _make_asv_result(
        commit_hash=commit_hash,
        machine=machine,
        env_name=env_name,
        python_ver=python_ver,
        results=results,
        durations=durations,
    )
    payload["results"] = results
    return _write_json(target, payload)


def _ok_row(value: float, duration: float) -> list:
    return [[value], [["1"]], "abc123", 1765845676840, duration]


def _failed_row() -> list:
    return [None, [["1"]], "abc123", 1765845676840]


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2))
    return path


def _temp_lib(tmp_path: Path):
    uri = f"lmdb://{tmp_path / 'store'}"
    ac = Arctic(uri)
    return uri, ac.get_library("asv_results", create_if_missing=True)


def test_asv_json_to_df_optional_worker_column(tmp_path):
    res_path = _write_json(
        tmp_path / "r.json",
        _make_asv_result(
            COMMIT_A,
            "ec2-worker-1",
            "virtualenv-py3.11-custom",
            "3.11.9",
            {"suite_a.Bench.time_one": _ok_row(0.5, 2.0)},
            {"<setup_cache suite_a:10>": 1.25},
        ),
    )

    legacy_df = tar.asv_json_to_df(str(res_path))
    assert "worker" not in legacy_df.columns
    assert list(legacy_df["test_name"]) == ["suite_a.Bench.time_one"]

    worker_df = tar.asv_json_to_df(str(res_path), worker="suite_a")
    assert "worker" in worker_df.columns
    assert list(worker_df["worker"]) == ["suite_a"]


def test_save_worker_artifacts_merges_and_skips_wheels(tmp_path):
    artifacts = tmp_path / "artifacts"
    # Nested artifact dir
    _write_json(
        artifacts / f"basic_ops-{SHORT_A}" / f"basic_ops-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "i3-large-1",
            "virtualenv-py3.11-a",
            "3.11.9",
            {"basic.Bench.time_read": _ok_row(0.1, 3.0)},
            {"<setup_cache basic:10>": 12.0},
        ),
    )
    # Flat artifact file
    _write_json(
        artifacts / f"list_ops-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "c6i-large-2",
            "virtualenv-py3.11-b",
            "3.11.10",
            {"list_ops.Bench.time_ls": _ok_row(0.2, 4.0)},
            {"<setup_cache list_ops:20>": 8.5},
        ),
    )
    # Second commit
    _write_json(
        artifacts / f"basic_ops-{SHORT_B}" / f"basic_ops-{SHORT_B}.json",
        _make_asv_result(
            COMMIT_B,
            "i3-large-1",
            "virtualenv-py3.11-a",
            "3.11.9",
            {"basic.Bench.time_read": _ok_row(0.15, 3.5)},
            {"<setup_cache basic:10>": 11.0},
        ),
    )
    # Ignored entries
    _write_json(artifacts / "wheel-cp311" / "meta.json", {"ignore": True})
    _write_json(artifacts / "benchmarks.json", {"version": 2})
    _write_json(artifacts / "machine.json", {"version": 1})

    _, lib = _temp_lib(tmp_path)
    with mock.patch.object(lib, "write", wraps=lib.write) as spy_write:
        rc = tar.save_worker_artifacts(lib, artifacts, expected_workers=["basic_ops", "list_ops"])

    assert rc == 1  # COMMIT_B is missing list_ops
    written_syms = [call.args[0] for call in spy_write.call_args_list]
    assert sorted(written_syms) == sorted([SHORT_A, SHORT_B])
    assert len(written_syms) == 2

    df_a = lib.read(SHORT_A).data
    assert set(df_a["worker"]) == {"basic_ops", "list_ops"}
    assert set(df_a["test_name"]) == {"basic.Bench.time_read", "list_ops.Bench.time_ls"}
    assert set(df_a["env_name"]) == {"virtualenv-py3.11-a", "virtualenv-py3.11-b"}
    assert lib.has_symbol(SHORT_B)


def test_save_worker_artifacts_missing_worker_still_saves_survivors(tmp_path, capsys):
    artifacts = tmp_path / "artifacts"
    _write_json(
        artifacts / f"alpha-lane-{SHORT_A}" / "res.json",
        _make_asv_result(
            COMMIT_A,
            "host-a",
            "env-a",
            "3.11.8",
            {"alpha.Bench.time_x": _ok_row(1.0, 2.5)},
            {"<setup_cache alpha:1>": 4.0},
        ),
    )
    _, lib = _temp_lib(tmp_path)
    rc = tar.save_worker_artifacts(lib, artifacts, expected_workers=["alpha-lane", "beta-lane"])

    assert rc == 1
    out = capsys.readouterr().out
    assert "beta-lane" in out
    assert SHORT_A in out
    assert lib.has_symbol(SHORT_A)
    assert set(lib.read(SHORT_A).data["worker"]) == {"alpha-lane"}


def test_save_worker_artifacts_no_artifacts_returns_1(tmp_path, capsys):
    artifacts = tmp_path / "artifacts"
    _write_json(artifacts / "wheel-linux" / "wheel.json", {"x": 1})
    _, lib = _temp_lib(tmp_path)

    rc = tar.save_worker_artifacts(lib, artifacts)
    assert rc == 1
    assert "no worker artifacts" in capsys.readouterr().out.lower()
    assert lib.list_symbols() == []


def test_save_worker_artifacts_rejects_duplicate_worker(tmp_path):
    artifacts = tmp_path / "artifacts"
    payload = _make_asv_result(
        COMMIT_A,
        "host-a",
        "env-a",
        "3.11",
        {"alpha.Bench.time_x": _ok_row(1.0, 2.0)},
        {},
    )
    _write_json(artifacts / f"alpha-{SHORT_A}" / "one.json", payload)
    _write_json(artifacts / f"alpha-{SHORT_A}.json", payload)
    _, lib = _temp_lib(tmp_path)

    with pytest.raises(ValueError, match="Duplicate"):
        tar.save_worker_artifacts(lib, artifacts)


def test_discover_worker_artifacts_rejects_wrong_json_count(tmp_path):
    empty_dir = tmp_path / "a1"
    (empty_dir / f"w1-{SHORT_A}").mkdir(parents=True)
    with pytest.raises(ValueError, match="Expected 1"):
        tar.discover_worker_artifacts(empty_dir)

    two_dir = tmp_path / "a2"
    payload = _make_asv_result(COMMIT_A, "h", "e", "3.11", {}, {})
    _write_json(two_dir / f"w1-{SHORT_A}" / "one.json", payload)
    _write_json(two_dir / f"w1-{SHORT_A}" / "two.json", payload)
    with pytest.raises(ValueError, match="Expected 1"):
        tar.discover_worker_artifacts(two_dir)

    ok_dir = tmp_path / "a3"
    _write_json(ok_dir / f"w1-{SHORT_A}" / "one.json", payload)
    _write_json(ok_dir / f"w1-{SHORT_A}" / "benchmarks.json", {"version": 2})
    _write_json(ok_dir / f"w1-{SHORT_A}" / "machine.json", {"version": 1})
    found = tar.discover_worker_artifacts(ok_dir)
    assert len(found) == 1
    assert found[0].worker == "w1"
    assert found[0].commit_hash == COMMIT_A


def test_df_to_asv_json_fleet_normalization_and_merged_durations(tmp_path):
    p1 = _write_json(
        tmp_path / "w1.json",
        _make_asv_result(
            COMMIT_A,
            "ec2-worker-1",
            "env-worker-1",
            "3.11.9",
            {
                "w1.Bench.time_a": _ok_row(1.0, 2.0),
                "w1.Bench.time_b": _ok_row(2.0, 3.0),
            },
            {"<setup_cache w1:1>": 10.0, "<build>": 100.0},
        ),
    )
    p2 = _write_json(
        tmp_path / "w2.json",
        _make_asv_result(
            COMMIT_A,
            "ec2-worker-2",
            "env-worker-2",
            "3.11.10",
            {"w2.Bench.time_c": _ok_row(3.0, 4.0)},
            {"<setup_cache w2:5>": 20.0, "<build>": 999.0},
        ),
    )
    merged = pd.concat(
        [tar.asv_json_to_df(str(p1), worker="w1"), tar.asv_json_to_df(str(p2), worker="w2")],
        ignore_index=True,
    )

    normalized = tar.df_to_asv_json(merged)
    assert normalized["params"]["machine"] == tar.FLEET_MACHINE_NAME == "ArcticDB-Medium-Runner"
    assert normalized["params"]["python"] == tar.FLEET_PYTHON == "3.11"
    assert normalized["env_name"] == tar.FLEET_ENV_NAME == "virtualenv-py3.11"
    assert normalized["python"] == "3.11"
    assert normalized["durations"] == {
        "<setup_cache w1:1>": 10.0,
        "<build>": 100.0,
        "<setup_cache w2:5>": 20.0,
    }
    assert set(normalized["results"]) == {"w1.Bench.time_a", "w1.Bench.time_b", "w2.Bench.time_c"}

    raw = tar.df_to_asv_json(merged, normalize_fleet=False)
    assert raw["params"]["machine"] == "ec2-worker-1"
    assert raw["env_name"] == "env-worker-1"
    assert raw["python"] == "3.11.9"

    legacy_df = tar.asv_json_to_df(str(p1))
    legacy_json = tar.df_to_asv_json(legacy_df)
    assert legacy_json["params"]["machine"] == "ec2-worker-1"
    assert legacy_json["env_name"] == "env-worker-1"
    assert legacy_json["python"] == "3.11.9"


def test_setup_machine_folder_does_not_mutate_params_and_creates_parents(tmp_path):
    params = {"arch": "x86_64", "machine": "ArcticDB-Medium-Runner"}
    json_data = {"params": params}
    machine_path = tmp_path / "deep" / "nested" / "ArcticDB-Medium-Runner"

    tar.setup_machine_folder(json_data, machine_path)

    assert "version" not in json_data["params"]
    saved = json.loads((machine_path / "machine.json").read_text())
    assert saved == {"arch": "x86_64", "machine": "ArcticDB-Medium-Runner", "version": 1}


def test_extract_commit_and_benchmarks_json(tmp_path):
    artifacts = tmp_path / "artifacts"
    _write_json(
        artifacts / f"w1-{SHORT_A}" / f"w1-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "host-1",
            "env-1",
            "3.11.9",
            {"w1.Bench.time_x": _ok_row(0.5, 1.5)},
            {"<setup_cache w1:1>": 3.0},
        ),
    )
    _, lib = _temp_lib(tmp_path)
    assert tar.save_worker_artifacts(lib, artifacts) == 0

    out_dir = tmp_path / "out" / "results"
    tar.extract_commit_result(lib, out_dir, SHORT_A)

    expected_file = out_dir / "ArcticDB-Medium-Runner" / f"{SHORT_A}-virtualenv-py3.11.json"
    assert expected_file.exists()
    assert (out_dir / "ArcticDB-Medium-Runner" / "machine.json").exists()
    assert json.loads((out_dir / "benchmarks.json").read_text()) == {"version": 2}

    # Existing benchmarks.json must not be overwritten
    sentinel = {"version": 2, "custom": True}
    (out_dir / "benchmarks.json").write_text(json.dumps(sentinel))
    tar.ensure_benchmarks_json(out_dir)
    assert json.loads((out_dir / "benchmarks.json").read_text()) == sentinel

    out_dir_all = tmp_path / "out_all"
    tar.extract_asv_results(lib, out_dir_all)
    assert json.loads((out_dir_all / "benchmarks.json").read_text()) == {"version": 2}


def test_analyze_asv_results_multi_worker_and_legacy(tmp_path, monkeypatch):
    summary_multi = tmp_path / "summary_multi.md"
    p1 = _write_json(
        tmp_path / "w1.json",
        _make_asv_result(
            COMMIT_A,
            "h1",
            "e1",
            "3.11",
            {
                "w1.Bench.time_a": _ok_row(0.1, 10.0),
                "w1.Bench.time_fail": _failed_row(),
            },
            {"<setup_cache w1:1>": 15.0},
        ),
    )
    p2 = _write_json(
        tmp_path / "w2.json",
        _make_asv_result(
            COMMIT_A,
            "h2",
            "e2",
            "3.11",
            {"w2.Bench.time_b": _ok_row(0.2, 20.0)},
            {"<setup_cache w2:2>": 25.0},
        ),
    )
    _, lib = _temp_lib(tmp_path)
    multi_df = pd.concat(
        [tar.asv_json_to_df(str(p1), worker="w1"), tar.asv_json_to_df(str(p2), worker="w2")],
        ignore_index=True,
    )
    lib.write(SHORT_A, multi_df)
    lib.write(SHORT_B, tar.asv_json_to_df(str(p1)))

    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_multi))
    tar.analyze_asv_results(lib, SHORT_A)
    multi_md = summary_multi.read_text()
    assert "Worker" in multi_md
    assert "`<setup_cache w1:1>`" in multi_md
    assert "`<setup_cache w2:2>`" in multi_md
    assert "`w1.Bench.time_a`" in multi_md
    assert "`w2.Bench.time_b`" in multi_md
    assert "w1" in multi_md and "w2" in multi_md

    summary_legacy = tmp_path / "summary_legacy.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_legacy))
    tar.analyze_asv_results(lib, SHORT_B)
    legacy_md = summary_legacy.read_text()
    assert "Worker" not in legacy_md
    assert "w1.Bench.time_a" in legacy_md
    assert "<setup_cache w1:1>" in legacy_md


def _run_script(script: Path, *args: str, cwd=None, env=None):
    return subprocess.run([sys.executable, str(script), *args], cwd=cwd, env=env, capture_output=True, text=True)


def test_parse_asv_literal_handles_special_floats_and_rejects_code():
    parsed = tar._parse_asv_literal("[[nan, inf, -inf, +1.5], {'k': (True, None)}]")
    assert math.isnan(parsed[0][0])
    assert parsed[0][1] == math.inf
    assert parsed[0][2] == -math.inf
    assert parsed[0][3] == 1.5
    assert parsed[1] == {"k": (True, None)}

    with pytest.raises(ValueError):
        tar._parse_asv_literal("__import__('os').system('echo bad')")
    for bad in ("foo", "{**d}", "-True", "~1", '-"x"'):
        with pytest.raises(ValueError):
            tar._parse_asv_literal(bad)


def test_transform_cli_save_artifacts_and_extract_commit(tmp_path):
    uri, _ = _temp_lib(tmp_path)
    artifacts = tmp_path / "artifacts"
    _write_json(
        artifacts / f"w1-{SHORT_A}" / f"w1-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "h1",
            "e1",
            "3.11.9",
            {"w1.Bench.time_x": _ok_row(1.0, 2.0)},
            {"<setup_cache w1:1>": 5.0},
        ),
    )

    missing_run = _run_script(
        TRANSFORM_SCRIPT,
        "--mode",
        "save-artifacts",
        "--results_path",
        str(artifacts),
        "--arcticdb_client_override",
        uri,
        "--expected-workers",
        "w1,w2",
    )
    assert missing_run.returncode == 1
    assert "w2" in missing_run.stdout

    ok_run = _run_script(
        TRANSFORM_SCRIPT,
        "--mode",
        "save-artifacts",
        "--results_path",
        str(artifacts),
        "--arcticdb_client_override",
        uri,
        "--expected-workers",
        "w1",
    )
    assert ok_run.returncode == 0

    out_dir = tmp_path / "extracted"
    extract_run = _run_script(
        TRANSFORM_SCRIPT,
        "--mode",
        "extract-commit",
        "--hash",
        SHORT_A,
        "--results_path",
        str(out_dir),
        "--arcticdb_client_override",
        uri,
    )
    assert extract_run.returncode == 0
    assert (out_dir / "benchmarks.json").exists()
    assert (out_dir / "ArcticDB-Medium-Runner" / f"{SHORT_A}-virtualenv-py3.11.json").exists()


def test_summarize_asv_run_legacy_mode(tmp_path):
    legacy_file = tmp_path / "python" / ".asv" / "results" / "host" / f"{SHORT_A}-env.json"
    _write_json(
        legacy_file,
        _make_asv_result(
            COMMIT_A,
            "host",
            "env",
            "3.11",
            {"suite.Bench.time_ok": _ok_row(0.1, 1.0)},
            {},
        ),
    )
    summary_ok = tmp_path / "summary_ok.md"
    res_ok = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_A,
        cwd=str(tmp_path),
        env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary_ok)},
    )
    assert res_ok.returncode == 0
    assert "All benchmarks executed successfully" in summary_ok.read_text()

    _write_json(
        legacy_file,
        _make_asv_result(
            COMMIT_A,
            "host",
            "env",
            "3.11",
            {"suite.Bench.time_bad": _failed_row()},
            {},
        ),
    )
    summary_fail = tmp_path / "summary_fail.md"
    res_fail = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_A,
        cwd=str(tmp_path),
        env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary_fail)},
    )
    assert res_fail.returncode == 1
    assert "`suite.Bench.time_bad`" in summary_fail.read_text()


def test_summarize_asv_run_artifacts_dir_modes(tmp_path):
    artifacts = tmp_path / "artifacts"
    _write_json(artifacts / "wheel-cp311" / "meta.json", {"ignore": True})
    _write_json(
        artifacts / f"w1-{SHORT_A}" / f"w1-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "h1",
            "e1",
            "3.11",
            {"w1.Bench.time_ok": _ok_row(0.1, 1.0)},
            {},
        ),
    )
    _write_json(
        artifacts / f"w2-{SHORT_A}.json",
        _make_asv_result(
            COMMIT_A,
            "h2",
            "e2",
            "3.11",
            {"w2.Bench.time_fail": _failed_row()},
            {},
        ),
    )
    # Different commit should be ignored for COMMIT_A
    _write_json(
        artifacts / f"w3-{SHORT_B}" / f"w3-{SHORT_B}.json",
        _make_asv_result(
            COMMIT_B,
            "h3",
            "e3",
            "3.11",
            {"w3.Bench.time_other": _ok_row(0.2, 1.0)},
            {},
        ),
    )

    # Failure + missing worker written to GITHUB_STEP_SUMMARY
    summary = tmp_path / "summary.md"
    res = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_A,
        "--artifacts-dir",
        str(artifacts),
        "--expected-workers",
        "w1,w2,w3",
        env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary)},
    )
    assert res.returncode == 1
    md = summary.read_text()
    assert "| Worker | Benchmark Name |" in md
    assert "| `w2` | `w2.Bench.time_fail` |" in md
    assert "| Missing Worker |" in md
    assert "| `w3` |" in md

    # Passing run prints to stdout when GITHUB_STEP_SUMMARY is unset
    env_no_summary = {k: v for k, v in os.environ.items() if k != "GITHUB_STEP_SUMMARY"}
    res_ok = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_B,
        "--artifacts-dir",
        str(artifacts),
        "--expected-workers",
        "w3",
        env=env_no_summary,
    )
    assert res_ok.returncode == 0
    assert "All benchmarks executed successfully" in res_ok.stdout

    # No matching artifacts exits 1
    res_none = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        "deadbeefdeadbeef",
        "--artifacts-dir",
        str(artifacts),
        env=env_no_summary,
    )
    assert res_none.returncode == 1
    assert "deadbeef" in res_none.stdout


def test_parse_expected_workers_deduplicates_preserving_order():
    assert sar.parse_expected_workers(" b , a, b , , c,a ") == ["b", "a", "c"]
    assert sar.parse_expected_workers(" , , ") is None
    assert sar.parse_expected_workers(None) is None


def test_artifact_prefix_stripping(tmp_path):
    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "suite_a", {"a.Bench.time_1": _ok_row(1.0, 2.0)}, prefix="asv-worker-")
    _write_worker_artifact(artifacts, "suite_b", {"b.Bench.time_1": _ok_row(1.0, 2.0)}, flat=True)
    found = sar.discover_worker_artifacts(artifacts)
    assert [a.worker for a in found] == ["suite_a", "suite_b"]


def test_summarize_validation_errors(tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        sar.discover_worker_artifacts(tmp_path / "missing")

    for bad_hash in (None, "", 12345):
        bad_dir = tmp_path / f"bad_{type(bad_hash).__name__}_{bad_hash}"
        payload = _make_asv_result()
        if bad_hash is None:
            payload.pop("commit_hash")
        else:
            payload["commit_hash"] = bad_hash
        _write_json(bad_dir / f"w1-{SHORT_A}.json", payload)
        with pytest.raises(ValueError, match="commit_hash"):
            sar.discover_worker_artifacts(bad_dir)

    dup_dir = tmp_path / "dup"
    _write_worker_artifact(dup_dir, "w1", {"w1.Bench.time_1": _ok_row(1.0, 2.0)})
    _write_worker_artifact(dup_dir, "w1", {"w1.Bench.time_1": _ok_row(1.0, 2.0)}, prefix="asv-worker-", flat=True)
    with pytest.raises(ValueError, match="Duplicate"):
        sar._discover_artifacts_for_commit(dup_dir, SHORT_A)


def test_empty_and_malformed_results_in_summarize_and_transform(tmp_path, monkeypatch, capsys):
    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "w_null", None)
    _write_worker_artifact(artifacts, "w_empty", {})
    _write_worker_artifact(artifacts, "w_list", {"w_list.Bench.empty": [], "w_list.Bench.none": None})
    _write_worker_artifact(artifacts, "w_ok", {"w_ok.Bench.good": _ok_row(0.5, 1.0)})

    # summarize_asv_run flags empty/null/[] results without crashing
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    with pytest.raises(SystemExit) as exc:
        sar.summarize_artifacts(COMMIT_A, str(artifacts))
    assert exc.value.code == 1
    md = summary.read_text()
    assert "| `w_null` | `<no benchmarks reported>` |" in md
    assert "| `w_empty` | `<no benchmarks reported>` |" in md
    assert "| `w_list` | `w_list.Bench.empty` |" in md
    assert "| `w_list` | `w_list.Bench.none` |" in md
    assert "| `w_ok` |" not in md.split("| Worker | Benchmarks |")[0]
    assert "| `w_ok` | 1 | 1 | 0 | 0 |" in md

    # asv_json_to_df handles empty/null results cleanly
    null_df = tar.asv_json_to_df(str(artifacts / f"w_null-{SHORT_A}" / f"w_null-{SHORT_A}.json"), worker="w_null")
    assert null_df.empty
    assert "worker" in null_df.columns

    # save_worker_artifacts saves survivors and exits 1 when empty workers exist
    _, lib = _temp_lib(tmp_path)
    rc = tar.save_worker_artifacts(lib, artifacts)
    assert rc == 1
    out = capsys.readouterr().out
    assert "w_null" in out and "w_empty" in out
    assert lib.has_symbol(SHORT_A)
    assert set(lib.read(SHORT_A).data["worker"]) == {"w_list", "w_ok"}


def test_save_worker_artifacts_require_all_workers_prevents_partial_write(tmp_path, capsys):
    uri, lib = _temp_lib(tmp_path)
    sentinel = pd.DataFrame({"sentinel": [1]})
    lib.write(SHORT_A, sentinel)

    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "w1", {"w1.Bench.time_1": _ok_row(1.0, 2.0)})

    # Python API skips overwriting on missing worker
    rc = tar.save_worker_artifacts(lib, artifacts, expected_workers=["w1", "w2"], require_all_workers=True)
    assert rc == 1
    assert list(lib.read(SHORT_A).data.columns) == ["sentinel"]

    # CLI flag enforces the same protection
    cli = _run_script(
        TRANSFORM_SCRIPT,
        "--mode",
        "save-artifacts",
        "--results_path",
        str(artifacts),
        "--arcticdb_client_override",
        uri,
        "--expected-workers",
        "w1,w2",
        "--require-all-workers",
    )
    assert cli.returncode == 1
    assert "skipping save" in cli.stdout.lower()
    assert list(lib.read(SHORT_A).data.columns) == ["sentinel"]

    # Also skips overwriting when an expected worker has empty results
    _write_worker_artifact(artifacts, "w2", {})
    rc_empty = tar.save_worker_artifacts(lib, artifacts, expected_workers=["w1", "w2"], require_all_workers=True)
    assert rc_empty == 1
    assert list(lib.read(SHORT_A).data.columns) == ["sentinel"]


def test_save_worker_artifacts_rejects_duplicate_test_name_across_workers(tmp_path):
    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "w1", {"shared.Bench.time_dup": _ok_row(1.0, 2.0)})
    _write_worker_artifact(artifacts, "w2", {"shared.Bench.time_dup": _ok_row(3.0, 4.0)})
    _, lib = _temp_lib(tmp_path)

    with pytest.raises(ValueError, match="Duplicate benchmark test_name"):
        tar.save_worker_artifacts(lib, artifacts)
    assert not lib.has_symbol(SHORT_A)


def _sharded_result_payload(
    values: list,
    stats_a: list | None,
    samples: list | None,
    *,
    params: list | None = None,
    version: str = "abc123",
    started_at: int = 1765845676840,
    duration: float = 10.0,
    result_columns: list[str] | None = None,
    durations: dict | None = None,
) -> dict:
    cols = result_columns or [
        "result",
        "params",
        "version",
        "started_at",
        "duration",
        "stats_ci_99_a",
        "stats_ci_99_b",
        "stats_q_25",
        "stats_q_75",
        "stats_number",
        "stats_repeat",
        "samples",
        "profile",
    ]
    payload = _make_asv_result(
        COMMIT_A,
        "host-1",
        "env-1",
        "3.11.9",
        {
            "resample.Resample.time_resample": [
                values,
                [["'bool'", "'int'", "'float'", "'str'"]] if params is None else params,
                version,
                started_at,
                duration,
                stats_a,
                None,
                None,
                None,
                None,
                None,
                samples,
            ]
        },
        durations or {},
    )
    payload["result_columns"] = cols
    return payload


def test_save_worker_artifacts_merges_param_sharded_benchmark(tmp_path):
    artifacts = tmp_path / "artifacts"
    p1 = _sharded_result_payload(
        [1.0, 2.0, float("nan"), float("nan")],
        [0.9, 1.9, None, None],
        [[1.0, 1.0], [2.0, 2.0], None, None],
        started_at=2000,
        duration=12.5,
        durations={"<setup_cache resample_bool:1>": 5.0},
    )
    p2 = _sharded_result_payload(
        [float("nan"), float("nan"), 3.0, 4.0],
        [None, None, 2.9, 3.9],
        [None, None, [3.0, 3.0], [4.0, 4.0]],
        started_at=1000,
        duration=15.0,
        durations={"<setup_cache resample_str:2>": 8.0},
    )
    _write_json(artifacts / f"resample_bool-{SHORT_A}" / f"resample_bool-{SHORT_A}.json", p1)
    _write_json(artifacts / f"resample_str-{SHORT_A}" / f"resample_str-{SHORT_A}.json", p2)

    _, lib = _temp_lib(tmp_path)
    assert tar.save_worker_artifacts(lib, artifacts, expected_workers=["resample_bool", "resample_str"]) == 0

    df = lib.read(SHORT_A).data
    assert len(df) == 1
    assert df["worker"].iloc[0] == "resample_bool,resample_str"

    out_dir = tmp_path / "extracted"
    tar.extract_commit_result(lib, out_dir, SHORT_A)
    out_json = json.loads((out_dir / "ArcticDB-Medium-Runner" / f"{SHORT_A}-virtualenv-py3.11.json").read_text())
    assert out_json["durations"] == {
        "<setup_cache resample_bool:1>": 5.0,
        "<setup_cache resample_str:2>": 8.0,
    }
    merged_res = out_json["results"]["resample.Resample.time_resample"]
    assert merged_res[0] == [1.0, 2.0, 3.0, 4.0]
    assert merged_res[1] == [["'bool'", "'int'", "'float'", "'str'"]]
    assert merged_res[2] == "abc123"
    assert merged_res[3] == 1000
    assert merged_res[4] == 27.5
    assert merged_res[5] == [0.9, 1.9, 2.9, 3.9]
    assert merged_res[11] == [[1.0, 1.0], [2.0, 2.0], [3.0, 3.0], [4.0, 4.0]]


def test_summarize_rejects_any_none_and_empty_param_results_while_allowing_nan_skips(tmp_path, monkeypatch):
    artifacts = tmp_path / "artifacts"
    _write_json(
        artifacts / f"w_all_none-{SHORT_A}" / "res.json",
        _sharded_result_payload([None, None, None, None], None, None),
    )
    _write_json(
        artifacts / f"w_partial_fail-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, None, float("nan"), float("nan")], None, None),
    )
    _write_json(
        artifacts / f"w_empty_list-{SHORT_A}" / "res.json",
        _sharded_result_payload([], None, None),
    )
    skipped_payload = _sharded_result_payload([float("nan"), float("nan")], None, None, params=[["'a'", "'b'"]])
    skipped_payload["results"]["resample.Resample.time_other"] = _ok_row(1.0, 2.0)
    _write_json(
        artifacts / f"w_skipped-{SHORT_A}" / "res.json",
        skipped_payload,
    )
    _write_json(
        artifacts / f"w_shard_ok-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, float("nan"), float("nan"), float("nan")], None, None),
    )
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    with pytest.raises(SystemExit) as exc:
        sar.summarize_artifacts(COMMIT_A, str(artifacts))
    assert exc.value.code == 1
    md = summary.read_text()
    failure_section = md.split("| Worker | Benchmarks |")[0]
    assert "| `w_all_none` | `resample.Resample.time_resample` |" in failure_section
    assert "| `w_partial_fail` | `resample.Resample.time_resample` |" in failure_section
    assert "| `w_empty_list` | `resample.Resample.time_resample` |" in failure_section
    assert "w_skipped" not in failure_section
    assert "w_shard_ok" not in failure_section
    assert "| `w_skipped` | 2 | 1 | 2 | 0 |" in md
    assert "| `w_shard_ok` | 1 | 1 | 3 | 0 |" in md


def test_save_worker_artifacts_merges_nan_skipped_and_preserves_owner_none_stats(tmp_path):
    artifacts = tmp_path / "artifacts"
    p1 = _sharded_result_payload(
        [1.0, float("nan"), float("nan"), float("nan")],
        None,
        [[1.0, 1.0], None, None, None],
        started_at=2000,
        duration=12.5,
        durations={"<build>": 100.0, "<setup_cache resample_bool:1>": 5.0},
    )
    p2 = _sharded_result_payload(
        [float("nan"), float("nan"), 3.0, float("nan")],
        [9.9, 8.8, 2.9, None],
        [None, None, [3.0, 3.0], None],
        started_at=1000,
        duration=15.0,
        durations={"<build>": 100.0, "<setup_cache resample_str:2>": 8.0},
    )
    _write_json(artifacts / f"resample_bool-{SHORT_A}" / "res.json", p1)
    _write_json(artifacts / f"resample_str-{SHORT_A}" / "res.json", p2)

    _, lib = _temp_lib(tmp_path)
    assert (
        tar.save_worker_artifacts(
            lib, artifacts, expected_workers=["resample_bool", "resample_str"], require_all_workers=True
        )
        == 0
    )

    out_dir = tmp_path / "extracted"
    tar.extract_commit_result(lib, out_dir, SHORT_A)
    out_json = json.loads((out_dir / "ArcticDB-Medium-Runner" / f"{SHORT_A}-virtualenv-py3.11.json").read_text())
    merged_res = out_json["results"]["resample.Resample.time_resample"]
    assert merged_res[0][0] == 1.0
    assert math.isnan(merged_res[0][1])
    assert merged_res[0][2] == 3.0
    assert math.isnan(merged_res[0][3])
    # Owner combo 0 had stats_ci_99_a=None on shard 1 and skipped combo 1 stays None, so shard 2's values must NOT leak
    assert merged_res[5] == [None, None, 2.9, None]
    assert merged_res[11] == [[1.0, 1.0], None, [3.0, 3.0], None]


def test_analyze_asv_results_does_not_double_count_merged_worker_durations(tmp_path):
    artifacts = tmp_path / "artifacts"
    p_bool = _sharded_result_payload(
        [1.0, float("nan")],
        None,
        None,
        params=[["'bool'", "'str'"]],
        durations={"<build>": 100.0, "<setup_cache resample_bool:1>": 5.0},
    )
    p_bool["results"]["resample.ResampleWide.time_wide"] = _ok_row(0.2, 3.0)
    p_str = _sharded_result_payload(
        [float("nan"), 2.0],
        None,
        None,
        params=[["'bool'", "'str'"]],
        durations={"<build>": 100.0, "<setup_cache resample_str:2>": 8.0},
    )
    _write_json(artifacts / f"resample_bool-{SHORT_A}" / "res.json", p_bool)
    _write_json(artifacts / f"resample_str-{SHORT_A}" / "res.json", p_str)

    _, lib = _temp_lib(tmp_path)
    assert tar.save_worker_artifacts(lib, artifacts) == 0

    # Partial overlap: resample_bool has an individual row; resample_str does not.
    cache_setup_df, _ = tar._build_analysis_tables(lib.read(SHORT_A).data)
    assert cache_setup_df[cache_setup_df["Step"] == "`<build>`"]["Duration (s)"].tolist() == [100.0]
    assert cache_setup_df[cache_setup_df["Step"] == "`<setup_cache resample_bool:1>`"]["Duration (s)"].tolist() == [5.0]
    assert cache_setup_df[cache_setup_df["Step"] == "`<setup_cache resample_str:2>`"]["Duration (s)"].tolist() == [8.0]

    # Full overlap: both constituent workers also have individual rows -> merged worker row skipped completely.
    p_str["results"]["resample.ResampleStr.time_other"] = _ok_row(0.3, 4.0)
    artifacts_full = tmp_path / "artifacts_full"
    _write_json(artifacts_full / f"resample_bool-{SHORT_A}" / "res.json", p_bool)
    _write_json(artifacts_full / f"resample_str-{SHORT_A}" / "res.json", p_str)
    _, lib_full = _temp_lib(tmp_path / "lib_full")
    assert tar.save_worker_artifacts(lib_full, artifacts_full) == 0

    cache_full_df, _ = tar._build_analysis_tables(lib_full.read(SHORT_A).data)
    assert not any("," in w for w in cache_full_df["Worker"])
    assert cache_full_df[cache_full_df["Step"] == "`<setup_cache resample_bool:1>`"]["Duration (s)"].tolist() == [5.0]
    assert cache_full_df[cache_full_df["Step"] == "`<setup_cache resample_str:2>`"]["Duration (s)"].tolist() == [8.0]


def test_save_worker_artifacts_require_all_workers_rejects_failed_none_combo_in_merged_param_row(tmp_path, capsys):
    _, lib = _temp_lib(tmp_path)
    sentinel = pd.DataFrame({"sentinel": [1]})
    lib.write(SHORT_A, sentinel)

    artifacts = tmp_path / "artifacts"
    p1 = _sharded_result_payload([1.0, None, float("nan"), float("nan")], None, None)
    p2 = _sharded_result_payload([float("nan"), float("nan"), 3.0, 4.0], None, None)
    _write_json(artifacts / f"w1-{SHORT_A}" / "res.json", p1)
    _write_json(artifacts / f"w2-{SHORT_A}" / "res.json", p2)

    rc = tar.save_worker_artifacts(lib, artifacts, expected_workers=["w1", "w2"], require_all_workers=True)
    assert rc == 1
    out = capsys.readouterr().out
    assert "resample.Resample.time_resample" in out
    assert "skipping save" in out.lower()
    assert list(lib.read(SHORT_A).data.columns) == ["sentinel"]


@pytest.mark.parametrize(
    "payload_a,payload_b,error_match",
    [
        (
            lambda: _sharded_result_payload([1.0, 2.0, float("nan"), float("nan")], None, None),
            lambda: _sharded_result_payload([float("nan"), 2.5, 3.0, float("nan")], None, None),
            "Duplicate benchmark param combo 1",
        ),
        (
            lambda: _sharded_result_payload([1.0, None, float("nan"), float("nan")], None, None),
            lambda: _sharded_result_payload([float("nan"), 2.5, 3.0, float("nan")], None, None),
            "Duplicate benchmark param combo 1",
        ),
        (
            lambda: _sharded_result_payload(
                [1.0, float("nan"), float("nan"), float("nan")], None, None, params=[["'a'", "'b'", "'c'", "'d'"]]
            ),
            lambda: _sharded_result_payload(
                [float("nan"), 2.0, float("nan"), float("nan")], None, None, params=[["'a'", "'b'", "'c'", "'x'"]]
            ),
            "Mismatched params",
        ),
        (
            lambda: _sharded_result_payload([1.0, float("nan"), float("nan"), float("nan")], None, None, version="v1"),
            lambda: _sharded_result_payload([float("nan"), 2.0, float("nan"), float("nan")], None, None, version="v2"),
            "Mismatched version",
        ),
        (
            lambda: _sharded_result_payload(
                [1.0, float("nan"), float("nan"), float("nan")],
                None,
                None,
                result_columns=["result", "params", "version"],
            ),
            lambda: _sharded_result_payload([float("nan"), 2.0, float("nan"), float("nan")], None, None),
            "Mismatched result_columns",
        ),
        (
            lambda: _sharded_result_payload([1.0, float("nan"), float("nan"), float("nan")], [0.9, 1.9], None),
            lambda: _sharded_result_payload(
                [float("nan"), 2.0, float("nan"), float("nan")], [None, None, 2.9, 3.9], None
            ),
            "Mismatched list length for column 'stats_ci_99_a'",
        ),
        (
            lambda: _sharded_result_payload([1.0, float("nan"), float("nan"), float("nan")], None, None),
            lambda: _sharded_result_payload(None, None, None),
            "Incomplete/failed shard",
        ),
        (
            lambda: _make_asv_result(
                COMMIT_A, "h1", "e1", "3.11", {"unparam.Bench.time_x": [1.0, [], "abc123", 1765845676840, 2.0]}
            ),
            lambda: _make_asv_result(
                COMMIT_A, "h2", "e2", "3.11", {"unparam.Bench.time_x": [3.0, [], "abc123", 1765845676840, 4.0]}
            ),
            "Duplicate benchmark test_name",
        ),
    ],
    ids=[
        "overlapping_combo",
        "overlapping_failed_and_numeric_combo",
        "mismatched_params",
        "mismatched_version",
        "mismatched_result_columns",
        "mismatched_per_combo_list_len",
        "failed_scalar_none_shard",
        "unparametrized_scalar_dup",
    ],
)
def test_save_worker_artifacts_rejects_overlapping_or_mismatched_shards(tmp_path, payload_a, payload_b, error_match):
    artifacts = tmp_path / "artifacts"
    _write_json(artifacts / f"w1-{SHORT_A}" / "res.json", payload_a())
    _write_json(artifacts / f"w2-{SHORT_A}" / "res.json", payload_b())
    _, lib = _temp_lib(tmp_path / "lib")
    with pytest.raises(ValueError, match=error_match):
        tar.save_worker_artifacts(lib, artifacts)
    assert not lib.has_symbol(SHORT_A)


def test_extract_accepts_str_json_path(tmp_path):
    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "w1", {"w1.Bench.time_1": _ok_row(1.0, 2.0)})
    _, lib = _temp_lib(tmp_path)
    assert tar.save_worker_artifacts(lib, artifacts) == 0

    out_one = str(tmp_path / "out_one")
    tar.extract_commit_result(lib, out_one, SHORT_A)
    assert (Path(out_one) / "benchmarks.json").exists()

    out_all = str(tmp_path / "out_all")
    tar.extract_asv_results(lib, out_all)
    assert (Path(out_all) / "benchmarks.json").exists()


def test_summarize_flags_partial_none_combo_across_sharded_workers(tmp_path):
    env_no_summary = {k: v for k, v in os.environ.items() if k != "GITHUB_STEP_SUMMARY"}

    ok_dir = tmp_path / "ok"
    _write_json(
        ok_dir / f"w1-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, float("nan"), float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    _write_json(
        ok_dir / f"w2-{SHORT_A}" / "res.json",
        _sharded_result_payload([float("nan"), 2.0, float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    ok_res = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_A,
        "--artifacts-dir",
        str(ok_dir),
        env=env_no_summary,
    )
    assert ok_res.returncode == 0
    assert "All benchmarks executed successfully" in ok_res.stdout

    fail_dir = tmp_path / "fail"
    _write_json(
        fail_dir / f"w1-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, float("nan"), None], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    _write_json(
        fail_dir / f"w2-{SHORT_A}" / "res.json",
        _sharded_result_payload([float("nan"), 2.0, float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    fail_res = _run_script(
        SUMMARIZE_SCRIPT,
        "--commit-hash",
        COMMIT_A,
        "--artifacts-dir",
        str(fail_dir),
        env=env_no_summary,
    )
    assert fail_res.returncode == 1
    assert "| `w1` | `resample.Resample.time_resample` |" in fail_res.stdout


def test_summarize_flags_all_nan_worker_and_reports_counts(tmp_path, monkeypatch):
    artifacts = tmp_path / "artifacts"
    all_nan = _sharded_result_payload([float("nan"), float("nan")], None, None, params=[["'a'", "'b'"]])
    all_nan["results"]["scalar.Bench.time_skip"] = [float("nan"), [], "abc123", 1765845676840, 1.0]
    _write_json(artifacts / f"w_all_nan-{SHORT_A}" / "res.json", all_nan)
    _write_json(
        artifacts / f"w_healthy-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, float("nan"), float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    _write_json(
        artifacts / f"w_partial_fail-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, None, float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )

    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    with pytest.raises(SystemExit) as exc:
        sar.summarize_artifacts(COMMIT_A, str(artifacts))
    assert exc.value.code == 1
    md = summary.read_text()
    assert "| `w_all_nan` | `<all benchmarks skipped (0 executed results)>` |" in md
    assert "| `w_all_nan` | 2 | 0 | 3 | 0 |" in md
    assert "| `w_healthy` | 1 | 1 | 2 | 0 |" in md
    assert "| `w_partial_fail` | 1 | 1 | 1 | 1 |" in md
    assert "w_healthy" not in md.split("| Worker | Benchmarks |")[0]
    assert "| `w_partial_fail` | `<all benchmarks skipped" not in md

    ok_artifacts = tmp_path / "ok_artifacts"
    _write_json(
        ok_artifacts / f"w_healthy-{SHORT_A}" / "res.json",
        _sharded_result_payload([1.0, float("nan"), float("nan")], None, None, params=[["'a'", "'b'", "'c'"]]),
    )
    ok_summary = tmp_path / "ok_summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(ok_summary))
    with pytest.raises(SystemExit) as ok_exc:
        sar.summarize_artifacts(COMMIT_A, str(ok_artifacts))
    assert ok_exc.value.code == 0
    ok_md = ok_summary.read_text()
    assert "All benchmarks executed successfully" in ok_md
    assert "| `w_healthy` | 1 | 1 | 2 | 0 |" in ok_md
    assert "| Worker | Benchmarks | Executed Combos | Skipped (NaN) | Failed Benchmarks |" in ok_md


@pytest.mark.parametrize(
    "bad_result",
    [
        "not-a-list",
        {},
        [float("inf")],
        [float("-inf")],
        ["error"],
        [True],
        [{}],
        [[1.0, float("inf")]],
        [[1.0, float("-inf")]],
        [[1.0, "error"]],
        [[1.0, True]],
        [[1.0, {}]],
    ],
)
def test_summarize_rejects_malformed_and_non_finite_values(tmp_path, monkeypatch, bad_result):
    artifacts = tmp_path / "artifacts"
    _write_worker_artifact(artifacts, "w_bad", {"w_bad.Bench.time_x": bad_result})
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    with pytest.raises(SystemExit) as exc:
        sar.summarize_artifacts(COMMIT_A, str(artifacts))
    assert exc.value.code == 1
    assert "| `w_bad` | `w_bad.Bench.time_x` |" in summary.read_text()
