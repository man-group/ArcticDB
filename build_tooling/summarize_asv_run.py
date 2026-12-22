"""
Copyright 2025 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import json
import math
import os
import glob
import re
import sys
from argparse import ArgumentParser
from dataclasses import dataclass
from pathlib import Path

_ARTIFACT_PREFIX = "asv-worker-"
_COMMIT_SUFFIX_RE = re.compile(r"-[0-9a-f]{8}$")
_IGNORED_JSON_NAMES = frozenset({"benchmarks.json", "machine.json"})


@dataclass(frozen=True)
class WorkerArtifact:
    worker: str
    commit_hash: str
    path: Path


@dataclass(frozen=True)
class WorkerCounts:
    benchmarks: int
    executed: int
    skipped: int
    failed: int


def parse_expected_workers(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    workers = list(dict.fromkeys(w.strip() for w in raw.split(",") if w.strip()))
    return workers or None


def write_summary(text: str):
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a") as summary:
            summary.write(text)
    else:
        print(text, end="")


def _resolve_dir_artifact(entry: Path) -> tuple[str, Path]:
    result_files = [p for p in sorted(entry.rglob("*.json")) if p.name not in _IGNORED_JSON_NAMES]
    if len(result_files) != 1:
        raise ValueError(
            f"Expected 1 result JSON in {entry}, found {len(result_files)}: {[str(p) for p in result_files]}"
        )
    return entry.name, result_files[0]


def _resolve_artifact_entry(entry: Path) -> tuple[str, Path] | None:
    if entry.name.startswith("wheel-"):
        return None
    if entry.is_dir():
        return _resolve_dir_artifact(entry)
    if entry.is_file() and entry.suffix == ".json" and entry.name not in _IGNORED_JSON_NAMES:
        return entry.stem, entry
    return None


def _load_artifact_json(result_path: Path) -> dict:
    with open(result_path, "r") as f:
        data = json.load(f)
    commit_hash = data.get("commit_hash")
    if not isinstance(commit_hash, str) or not commit_hash:
        raise ValueError(f"Result JSON {result_path} is missing a valid commit_hash")
    return data


def _iter_worker_artifacts(artifacts_dir: str | Path):
    root = Path(artifacts_dir)
    if not root.is_dir():
        raise ValueError(f"Artifacts directory does not exist: {root}")
    for entry in sorted(root.iterdir()):
        resolved = _resolve_artifact_entry(entry)
        if resolved is None:
            continue
        artifact_name, result_path = resolved
        data = _load_artifact_json(result_path)
        worker = _COMMIT_SUFFIX_RE.sub("", artifact_name.removeprefix(_ARTIFACT_PREFIX))
        yield WorkerArtifact(worker=worker, commit_hash=data["commit_hash"], path=result_path), data


def discover_worker_artifacts(artifacts_dir: str | Path) -> list[WorkerArtifact]:
    return [artifact for artifact, _ in _iter_worker_artifacts(artifacts_dir)]


def _discover_artifacts_for_commit(artifacts_dir: str | Path, shortened_hash: str) -> dict[str, dict]:
    matched = {}
    for artifact, data in _iter_worker_artifacts(artifacts_dir):
        if artifact.commit_hash[:8] != shortened_hash:
            continue
        if artifact.worker in matched:
            raise ValueError(f"Duplicate artifact for commit {shortened_hash} and worker {artifact.worker}")
        matched[artifact.worker] = data
    return matched


def _is_nan(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isnan(value)


def _is_executed_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and not math.isnan(value)


def _tally_benchmark_result(result: object) -> tuple[int, int, bool]:
    if not result or result[0] is None:
        return 0, 0, True
    raw = result[0]
    if not isinstance(raw, list):
        return (1, 0, False) if _is_executed_number(raw) else (0, int(_is_nan(raw)), False)
    if not raw:
        return 0, 0, True
    executed = sum(1 for val in raw if _is_executed_number(val))
    skipped = sum(1 for val in raw if _is_nan(val))
    return executed, skipped, any(val is None for val in raw)


def _summarize_worker_results(worker: str, data: dict) -> tuple[WorkerCounts, list[tuple[str, str]]]:
    results = data.get("results") or {}
    if not results:
        return WorkerCounts(0, 0, 0, 0), [(worker, "<no benchmarks reported>")]

    executed = 0
    skipped = 0
    failed = 0
    worker_failures: list[tuple[str, str]] = []
    for bench_name, result in results.items():
        bench_exec, bench_skip, is_failed = _tally_benchmark_result(result)
        executed += bench_exec
        skipped += bench_skip
        if is_failed:
            failed += 1
            worker_failures.append((worker, bench_name))

    if executed == 0 and not worker_failures:
        worker_failures.append((worker, "<all benchmarks skipped (0 executed results)>"))
    return WorkerCounts(len(results), executed, skipped, failed), worker_failures


def _collect_worker_stats(
    matched: dict[str, dict],
) -> tuple[dict[str, WorkerCounts], list[tuple[str, str]]]:
    counts: dict[str, WorkerCounts] = {}
    failures: list[tuple[str, str]] = []
    for worker, data in sorted(matched.items()):
        worker_counts, worker_failures = _summarize_worker_results(worker, data)
        counts[worker] = worker_counts
        failures.extend(worker_failures)
    return counts, failures


def _collect_failures(matched: dict[str, dict]) -> list[tuple[str, str]]:
    _, failures = _collect_worker_stats(matched)
    return failures


def _format_counts_section(counts: dict[str, WorkerCounts]) -> list[str]:
    rows = [
        f"| `{worker}` | {c.benchmarks} | {c.executed} | {c.skipped} | {c.failed} |"
        for worker, c in sorted(counts.items())
    ]
    return [
        "",
        "| Worker | Benchmarks | Executed | Skipped (NaN) | Failed |",
        "| :--- | ---: | ---: | ---: | ---: |",
        *rows,
    ]


def _format_missing_section(missing: list[str]) -> list[str]:
    rows = [f"| `{worker}` |" for worker in missing]
    return ["", "❌ **Missing expected workers:**", "", "| Missing Worker |", "| :--- |", *rows]


def _format_failures_section(failures: list[tuple[str, str]]) -> list[str]:
    rows = [f"| `{worker}` | `{bench_name}` |" for worker, bench_name in sorted(failures)]
    return [
        "",
        "❌ **The following benchmarks failed:**",
        "",
        "| Worker | Benchmark Name |",
        "| :--- | :--- |",
        *rows,
        "",
        "> Check the failing worker job logs for specific tracebacks.",
    ]


def _format_failure_report(
    shortened_hash: str,
    missing: list[str],
    failures: list[tuple[str, str]],
    counts: dict[str, WorkerCounts],
) -> str:
    lines = ["### 🚀 ASV Benchmark Report"]
    if not counts:
        lines.append(f"❌ **No worker artifacts found for commit `{shortened_hash}`.**")
    if missing:
        lines.extend(_format_missing_section(missing))
    if failures:
        lines.extend(_format_failures_section(failures))
    if counts and not missing and not failures:
        lines.append("✅ All benchmarks executed successfully!")
    if counts:
        lines.extend(_format_counts_section(counts))
    return "\n".join(lines) + "\n"


def summarize_artifacts(commit_hash: str, artifacts_dir: str, expected_workers=None):
    assert commit_hash, "commit_hash must be provided but was blank"
    shortened_hash = commit_hash[:8]
    matched = _discover_artifacts_for_commit(artifacts_dir, shortened_hash)
    counts, failures = _collect_worker_stats(matched)
    missing = [w for w in expected_workers or [] if w not in matched]
    has_issues = not matched or bool(missing) or bool(failures)

    write_summary(_format_failure_report(shortened_hash, missing, failures, counts))

    if has_issues:
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            print("Check the workflow Summary page for a report on ASV failures.")
        sys.exit(1)
    print("There were no ASV execution failures to report.")
    sys.exit(0)


def main(commit_hash: str):
    assert commit_hash, "commit_hash must be provided but was blank"
    shortened_hash = commit_hash[:8]
    failures = []
    # Search for all result files in the asv results directory
    results_pattern = f"*/.asv/results/*/{shortened_hash}*-*.json"
    result_files = glob.glob(results_pattern, recursive=True)
    assert (
        len(result_files) == 1
    ), f"Expected one result file matching pattern {results_pattern} but found {result_files}"
    result_file = result_files[0]
    with open(result_file, "r") as f:
        data = json.load(f)
        # Results are stored in a dictionary; failed ones are null
        for bench_name, result in data.get("results", {}).items():
            if result[0] is None:
                failures.append(bench_name)

    # Write to GitHub Step Summary
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        summary.write("### 🚀 ASV Benchmark Report\n")
        if failures:
            summary.write("❌ **The following benchmarks failed:**\n\n")
            summary.write("| Benchmark Name |\n")
            summary.write("| :--- |\n")
            for f in sorted(set(failures)):
                summary.write(f"| `{f}` |\n")
            summary.write("\n> Check the 'Benchmark given commit' step logs for specific tracebacks.")
        else:
            summary.write("✅ All benchmarks executed successfully!\n")

    if failures:
        print("Check the workflow Summary page for a report on ASV failures.")
        sys.exit(1)
    else:
        print("There were no ASV execution failures to report.")
        sys.exit(0)


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("--commit-hash", help="Commit hash to summarize results for", required=True)
    parser.add_argument(
        "--artifacts-dir",
        help="Directory containing downloaded worker artifacts (<worker>-<sha8>/*.json or flat JSON files)",
        default=None,
    )
    parser.add_argument(
        "--expected-workers",
        help="Optional comma-separated list of expected worker names (used with --artifacts-dir)",
        default=None,
    )
    args = parser.parse_args()
    if args.artifacts_dir is not None:
        summarize_artifacts(
            args.commit_hash, args.artifacts_dir, expected_workers=parse_expected_workers(args.expected_workers)
        )
    else:
        main(args.commit_hash)
