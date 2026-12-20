"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import re
import stat
import sys
from pathlib import Path

import pytest

import run_benchmarks_sharded as rbs


def _write_fake_benchmark_binary(
    path: Path,
    benchmarks: list[str],
    *,
    fail_on: str = "",
    error_on: str = "",
    drop_on: str = "",
) -> Path:
    path.write_text(
        f"""#!{sys.executable}
import json, pathlib, re, sys

BENCHMARKS = {benchmarks!r}
FAIL_ON = {fail_on!r}
ERROR_ON = {error_on!r}
DROP_ON = {drop_on!r}

list_tests = False
filt = None
out_path = None
min_time = None

for arg in sys.argv[1:]:
    if arg == "--benchmark_list_tests=true":
        list_tests = True
    elif arg.startswith("--benchmark_filter="):
        filt = arg.split("=", 1)[1]
    elif arg.startswith("--benchmark_out="):
        out_path = arg.split("=", 1)[1]
    elif arg.startswith("--benchmark_min_time="):
        min_time = arg.split("=", 1)[1]

def matches(name: str, expr: str | None) -> bool:
    if not expr:
        return True
    if expr.startswith("-"):
        return re.search(expr[1:], name) is None
    return re.search(expr, name) is not None

selected = [b for b in BENCHMARKS if matches(b, filt)]

if list_tests:
    for b in selected:
        print(b)
    sys.exit(0)

entries = []
for b in selected:
    if b == FAIL_ON:
        print(f"CRASH in {{b}}", file=sys.stderr)
        sys.exit(2)
    if b == DROP_ON:
        continue
    print(f"{{b}}  1.23 ms  min_time={{min_time}}")
    entry = {{"name": b, "run_name": b, "run_type": "iteration"}}
    if b == ERROR_ON:
        entry["error_occurred"] = True
    entries.append(entry)

if out_path:
    pathlib.Path(out_path).write_text(json.dumps({{"benchmarks": entries}}), encoding="utf-8")
""",
        encoding="utf-8",
    )
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def test_escape_and_build_filter_regex_matches_exact_names_only():
    names = [
        "BM_hash_grouping_int<int8_t>/100000/10/2",
        "BM_symbol_list_load/100000/iterations:3",
        "BM_weird[a+b](c.d)$^*?{1}|x",
    ]
    regex = rbs.build_filter_regex(names)
    compiled = re.compile(regex)
    for name in names:
        assert compiled.search(name) is not None
        assert compiled.search(f"{name}_extra") is None
        assert compiled.search(f"prefix_{name}") is None


def test_partition_benchmarks_strides_families_and_caps_regex_length():
    names = [f"BM_slow_family/{i}" for i in range(4)] + [f"BM_fast_family/{i}" for i in range(8)]
    batches = rbs.partition_benchmarks(names, batch_size=4, max_regex_len=1024)
    flattened = [item for batch in batches for item in batch]
    assert sorted(flattened) == sorted(names)
    assert len(flattened) == len(names)
    # Slow family items should not all be concentrated in one batch.
    assert max(sum(1 for x in batch if x.startswith("BM_slow_family/")) for batch in batches) < 4

    # Tiny max_regex_len splits oversized batches cleanly without dropping any names.
    split_batches = rbs.partition_benchmarks(names, batch_size=4, max_regex_len=40)
    assert sorted(item for b in split_batches for item in b) == sorted(names)
    for b in split_batches:
        assert len(b) == 1 or len(rbs.build_filter_regex(b)) <= 40


@pytest.mark.skipif(
    sys.platform == "win32", reason="POSIX shebang fake binary; resolve_binary .exe handling tested separately"
)
def test_run_benchmarks_sharded_runs_all_matching_cases_in_parallel(tmp_path, capsys):
    benchmarks = [
        "BM_hash_grouping_int<int8_t>/100000/10/2",
        "BM_hash_grouping_int<int64_t>/100000/100000/2",
        "BM_symbol_list_load/100000/iterations:3",
        "BM_symbol_list_load/300000/iterations:3",
        "BM_symbol_list_load/1000000/iterations:3",
        "BM_symbol_list_load_many_entries/100/100/iterations:1",
        "BM_symbol_list_load_many_entries/1000/1000/iterations:1",
        "BM_resample/100000/10/1000/1",
    ]
    binary = _write_fake_benchmark_binary(tmp_path / "benchmarks", benchmarks)

    rc = rbs.main(
        [
            "--binary",
            str(binary),
            "--workers",
            "4",
            "--min-time",
            "2x",
            "--batch-size",
            "2",
            "--filter",
            "-(BM_symbol_list_load/1000000|BM_symbol_list_load_many_entries/1000/1000)",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "Executed 6/6 C++ benchmarks" in out
    assert "min_time=2x" in out
    assert "BM_symbol_list_load/1000000/iterations:3" not in out
    assert "BM_symbol_list_load_many_entries/1000/1000/iterations:1" not in out
    assert "BM_symbol_list_load/100000/iterations:3" in out

    rc_eq = rbs.main(
        [
            "--binary",
            str(binary),
            "--workers",
            "4",
            "--min-time",
            "2x",
            "--batch-size",
            "2",
            "--filter=-(BM_symbol_list_load/1000000|BM_symbol_list_load_many_entries/1000/1000)",
        ]
    )
    assert rc_eq == 0
    assert "Executed 6/6 C++ benchmarks" in capsys.readouterr().out


@pytest.mark.skipif(
    sys.platform == "win32", reason="POSIX shebang fake binary; resolve_binary .exe handling tested separately"
)
def test_run_benchmarks_sharded_fails_on_crash_error_or_missing_execution(tmp_path, capsys):
    benchmarks = ["BM_a/1", "BM_b/2", "BM_c/3", "BM_d/4"]
    cfg = rbs.BenchmarkRunConfig(workers=2, batch_size=2)

    crash_bin = _write_fake_benchmark_binary(tmp_path / "bench_crash", benchmarks, fail_on="BM_c/3")
    assert rbs.run_benchmarks(str(crash_bin), cfg) == 1
    assert "exited with code 2" in capsys.readouterr().err

    error_bin = _write_fake_benchmark_binary(tmp_path / "bench_error", benchmarks, error_on="BM_b/2")
    assert rbs.run_benchmarks(str(error_bin), cfg) == 1
    assert "reported errors in: ['BM_b/2']" in capsys.readouterr().err

    drop_bin = _write_fake_benchmark_binary(tmp_path / "bench_drop", benchmarks, drop_on="BM_d/4")
    assert rbs.run_benchmarks(str(drop_bin), cfg) == 1
    assert "did not execute: ['BM_d/4']" in capsys.readouterr().err


def test_resolve_binary_accepts_windows_exe_suffix(tmp_path):
    exe = tmp_path / "benchmarks.exe"
    exe.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    exe.chmod(exe.stat().st_mode | stat.S_IXUSR)
    assert rbs.resolve_binary(str(tmp_path / "benchmarks")) == str(exe)

    with pytest.raises(FileNotFoundError):
        rbs.resolve_binary(str(tmp_path / "does_not_exist"))
