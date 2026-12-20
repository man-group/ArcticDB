"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Sequence

_REGEX_METACHARS = frozenset(r"\.^$*+?()[]{}|")


@dataclasses.dataclass(frozen=True)
class BenchmarkRunConfig:
    workers: int = 4
    min_time: str = "2x"
    time_unit: str = "ms"
    filter_expr: str | None = None
    batch_size: int = 4
    max_regex_len: int = 1024


@dataclasses.dataclass(frozen=True)
class BatchResult:
    index: int
    expected_names: tuple[str, ...]
    returncode: int
    stdout: str
    stderr: str
    executed_names: tuple[str, ...]
    errored_names: tuple[str, ...]
    json_error: str | None

    def errors(self) -> list[str]:
        batch_num = self.index + 1
        messages: list[str] = []
        if self.returncode != 0:
            messages.append(f"::error::Benchmark batch {batch_num} exited with code {self.returncode}")
        if self.json_error is not None:
            messages.append(f"::error::Benchmark batch {batch_num}: {self.json_error}")
        if self.errored_names:
            messages.append(f"::error::Benchmark batch {batch_num} reported errors in: {list(self.errored_names)}")
        return messages


def resolve_binary(binary: str) -> str:
    candidate = Path(binary)
    if candidate.is_file() and os.access(candidate, os.X_OK):
        return str(candidate)
    exe_candidate = Path(f"{binary}.exe")
    if exe_candidate.is_file() and os.access(exe_candidate, os.X_OK):
        return str(exe_candidate)
    raise FileNotFoundError(f"Benchmark binary is not executable: {binary}")


def escape_benchmark_regex(name: str) -> str:
    return "".join(f"\\{ch}" if ch in _REGEX_METACHARS else ch for ch in name)


def build_filter_regex(names: Sequence[str]) -> str:
    if not names:
        raise ValueError("Cannot build benchmark filter regex for empty batch")
    if len(names) == 1:
        return f"^{escape_benchmark_regex(names[0])}$"
    joined = "|".join(escape_benchmark_regex(name) for name in names)
    return f"^({joined})$"


def _split_to_max_regex_len(batch: list[str], max_regex_len: int) -> list[list[str]]:
    if len(batch) <= 1 or len(build_filter_regex(batch)) <= max_regex_len:
        return [batch]
    mid = len(batch) // 2
    return _split_to_max_regex_len(batch[:mid], max_regex_len) + _split_to_max_regex_len(batch[mid:], max_regex_len)


def partition_benchmarks(
    names: Sequence[str],
    *,
    batch_size: int = 4,
    max_regex_len: int = 1024,
) -> list[list[str]]:
    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}")
    if max_regex_len < 16:
        raise ValueError(f"max_regex_len must be >= 16, got {max_regex_len}")
    if not names:
        return []

    # Stride across benchmark families so slow sibling cases land in distinct batches and run in parallel.
    num_batches = math.ceil(len(names) / batch_size)
    strided = [list(names[i::num_batches]) for i in range(num_batches)]
    result: list[list[str]] = []
    for batch in strided:
        result.extend(_split_to_max_regex_len(batch, max_regex_len))
    return result


def discover_benchmarks(binary_path: str, filter_expr: str | None = None) -> list[str]:
    cmd = [binary_path, "--benchmark_list_tests=true"]
    if filter_expr:
        cmd.append(f"--benchmark_filter={filter_expr}")
    proc = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Benchmark discovery failed (exit={proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}"
        )

    discovered: list[str] = []
    seen: set[str] = set()
    duplicates: list[str] = []
    for raw_line in proc.stdout.splitlines():
        name = raw_line.strip()
        if not name:
            continue
        if name in seen:
            duplicates.append(name)
            continue
        seen.add(name)
        discovered.append(name)

    if duplicates:
        print(
            f"Warning: deduplicated {len(duplicates)} duplicate benchmark name(s): {duplicates[:5]}",
            file=sys.stderr,
        )
    if not discovered:
        raise RuntimeError(f"No benchmarks discovered by {binary_path} (filter={filter_expr!r})")
    return discovered


def _load_benchmark_entries(json_path: Path) -> tuple[list[object] | None, str | None]:
    if not json_path.is_file() or json_path.stat().st_size == 0:
        return None, f"Missing or empty JSON output: {json_path}"
    try:
        payload = json.loads(json_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"Invalid JSON output in {json_path}: {exc}"
    entries = payload.get("benchmarks") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        return None, f"JSON output missing 'benchmarks' list in {json_path}"
    return entries, None


def _extract_executed_and_errored(entries: Sequence[object]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    executed: list[str] = []
    errored: list[str] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        run_type = entry.get("run_type")
        if run_type and run_type != "iteration":
            continue
        name = entry.get("run_name") or entry.get("name")
        if not isinstance(name, str) or not name:
            continue
        executed.append(name)
        if entry.get("error_occurred"):
            errored.append(name)
    return tuple(executed), tuple(errored)


def _parse_benchmark_json(json_path: Path) -> tuple[tuple[str, ...], tuple[str, ...], str | None]:
    entries, error = _load_benchmark_entries(json_path)
    if error is not None or entries is None:
        return (), (), error
    executed, errored = _extract_executed_and_errored(entries)
    return executed, errored, None


def run_batch(
    binary_path: str,
    batch_index: int,
    names: Sequence[str],
    config: BenchmarkRunConfig,
    out_dir: Path,
) -> BatchResult:
    json_path = out_dir / f"batch_{batch_index}.json"
    regex = build_filter_regex(names)
    cmd = [
        binary_path,
        f"--benchmark_time_unit={config.time_unit}",
        f"--benchmark_min_time={config.min_time}",
        f"--benchmark_filter={regex}",
        f"--benchmark_out={json_path}",
        "--benchmark_out_format=json",
    ]
    proc = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", check=False)
    executed, errored, json_error = _parse_benchmark_json(json_path)
    return BatchResult(
        index=batch_index,
        expected_names=tuple(names),
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        executed_names=executed,
        errored_names=errored,
        json_error=json_error,
    )


def _print_batch_output(res: BatchResult, total_batches: int) -> None:
    print(
        f"=== Benchmark batch {res.index + 1}/{total_batches} ({len(res.expected_names)} cases, exit={res.returncode}) ==="
    )
    if res.stdout:
        print(res.stdout, end="" if res.stdout.endswith("\n") else "\n")
    if res.stderr:
        print(res.stderr, end="" if res.stderr.endswith("\n") else "\n", file=sys.stderr)


def _report_batch_results(results: Sequence[BatchResult], total_batches: int) -> tuple[bool, set[str]]:
    failed = False
    executed_all: set[str] = set()
    for res in results:
        _print_batch_output(res, total_batches)
        for error_msg in res.errors():
            print(error_msg, file=sys.stderr)
            failed = True
        executed_all.update(res.executed_names)
    return failed, executed_all


def run_benchmarks(binary: str, config: BenchmarkRunConfig = BenchmarkRunConfig()) -> int:
    if config.workers < 1:
        raise ValueError(f"workers must be >= 1, got {config.workers}")

    binary_path = resolve_binary(binary)
    discovered = discover_benchmarks(binary_path, config.filter_expr)
    batches = partition_benchmarks(discovered, batch_size=config.batch_size, max_regex_len=config.max_regex_len)
    effective_workers = min(config.workers, len(batches))

    print(
        f"Running {len(discovered)} C++ benchmarks across {len(batches)} batch(es) "
        f"with {effective_workers} worker(s) (min_time={config.min_time}, filter={config.filter_expr or '<none>'})"
    )
    start = time.monotonic()

    results: list[BatchResult] = []
    with tempfile.TemporaryDirectory(prefix="run_benchmarks_sharded_") as tmp_dir_str:
        out_dir = Path(tmp_dir_str)
        with concurrent.futures.ThreadPoolExecutor(max_workers=effective_workers) as executor:
            futures = [
                executor.submit(run_batch, binary_path, idx, batch, config, out_dir)
                for idx, batch in enumerate(batches)
            ]
            for future in concurrent.futures.as_completed(futures):
                results.append(future.result())

    results.sort(key=lambda res: res.index)
    elapsed = time.monotonic() - start
    failed, executed_all = _report_batch_results(results, len(batches))

    missing = [name for name in discovered if name not in executed_all]
    if missing:
        print(
            f"::error::{len(missing)} discovered benchmark(s) did not execute: {missing[:10]}",
            file=sys.stderr,
        )
        failed = True

    executed_count = len(discovered) - len(missing)
    print(
        f"Executed {executed_count}/{len(discovered)} C++ benchmarks "
        f"across {len(batches)} batch(es) ({effective_workers} worker(s)) in {elapsed:.1f}s"
    )
    return 1 if failed else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run Google Benchmark cases in parallel batches with full coverage verification."
    )
    parser.add_argument("--binary", required=True, help="Path to the compiled Google Benchmark binary.")
    parser.add_argument("--workers", type=int, default=4, help="Maximum concurrent benchmark worker processes.")
    parser.add_argument(
        "--min-time",
        default="2x",
        help="Value passed to --benchmark_min_time (e.g. '2x', '20x', '0.01s').",
    )
    parser.add_argument("--time-unit", default="ms", help="Value passed to --benchmark_time_unit (default: ms).")
    parser.add_argument("--filter", default="", help="Optional --benchmark_filter expression applied during discovery.")
    parser.add_argument("--batch-size", type=int, default=4, help="Target number of benchmark cases per batch.")
    parser.add_argument(
        "--max-regex-len",
        type=int,
        default=1024,
        help="Maximum character length of a batch --benchmark_filter regex.",
    )
    return parser


def _normalize_filter_argv(argv: Sequence[str]) -> list[str]:
    """Rewrite `--filter -<expr>` to `--filter=-<expr>` so argparse accepts leading-dash negation filters."""
    normalized: list[str] = []
    idx = 0
    while idx < len(argv):
        arg = argv[idx]
        if arg == "--filter" and idx + 1 < len(argv):
            normalized.append(f"--filter={argv[idx + 1]}")
            idx += 2
            continue
        normalized.append(arg)
        idx += 1
    return normalized


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    args = parser.parse_args(_normalize_filter_argv(raw_argv))
    config = BenchmarkRunConfig(
        workers=args.workers,
        min_time=args.min_time,
        time_unit=args.time_unit,
        filter_expr=args.filter or None,
        batch_size=args.batch_size,
        max_regex_len=args.max_regex_len,
    )
    return run_benchmarks(args.binary, config)


if __name__ == "__main__":
    sys.exit(main())
