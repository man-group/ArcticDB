"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Sequence

WHEEL_GIT_PATHS: tuple[str, ...] = (
    "cpp",
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    ".gitmodules",
    ".github/workflows/build_steps.yml",
    "build_tooling/prep_cpp_build.sh",
    "build_tooling/vcpkg_caching.sh",
    "build_tooling/s3_archive_cache_lib.sh",
    "build_tooling/vcpkg_installed_cache.sh",
    "build_tooling/build_many_linux_image.sh",
    "build_tooling/compute_cpp_hash.py",
    "build_tooling/repack_wheel.py",
    "LICENSE.txt",
    "NOTICE.txt",
)

CONDA_GIT_PATHS: tuple[str, ...] = (
    "cpp",
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    "environment-dev.yml",
    ".gitmodules",
    ".github/actions/setup_conda_env/action.yml",
    ".github/workflows/compile_and_test_with_conda.yml",
    "build_tooling/s3_archive_cache_lib.sh",
    "build_tooling/conda_env_cache.sh",
    "build_tooling/compute_cpp_hash.py",
)

WHEEL_CPP_TESTS_GIT_PATHS: tuple[str, ...] = (
    "cpp",
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    ".gitmodules",
    ".github/workflows/build_steps.yml",
    "docker/Dockerfile",
    "docker/Dockerfile_clang",
    "build_tooling/prep_cpp_build.sh",
    "build_tooling/vcpkg_caching.sh",
    "build_tooling/s3_archive_cache_lib.sh",
    "build_tooling/vcpkg_installed_cache.sh",
    "build_tooling/run_gtest_sharded.sh",
    "build_tooling/run_benchmarks_sharded.py",
    "build_tooling/compute_cpp_hash.py",
)

CONDA_CPP_TESTS_GIT_PATHS: tuple[str, ...] = (
    "cpp",
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    "environment-dev.yml",
    ".gitmodules",
    ".github/actions/setup_conda_env/action.yml",
    ".github/workflows/compile_and_test_with_conda.yml",
    "build_tooling/s3_archive_cache_lib.sh",
    "build_tooling/conda_env_cache.sh",
    "build_tooling/run_gtest_sharded.sh",
    "build_tooling/compute_cpp_hash.py",
)

MODES: tuple[str, ...] = ("wheel", "conda", "cpp-tests")

_GIT_PATH_TABLE: dict[tuple[str, bool], tuple[str, tuple[str, ...]]] = {
    ("wheel", False): ("wheel", WHEEL_GIT_PATHS),
    ("conda", True): ("conda", CONDA_GIT_PATHS),
    ("cpp-tests", False): ("cpp-tests-wheel", WHEEL_CPP_TESTS_GIT_PATHS),
    ("cpp-tests", True): ("cpp-tests-conda", CONDA_CPP_TESTS_GIT_PATHS),
}


@dataclasses.dataclass(frozen=True)
class HashResult:
    mode: str
    variant: str
    tree_entries_count: int
    submodule_count: int
    tree_hash: str
    conda_env_hash: str | None
    conda_packages_count: int
    extras: tuple[tuple[str, str], ...]
    cpp_hash: str
    cache_key: str


def select_git_paths(mode: str, has_conda_json: bool) -> tuple[str, tuple[str, ...]]:
    if mode not in MODES:
        raise ValueError(f"Unsupported mode: {mode!r}")
    selected = _GIT_PATH_TABLE.get((mode, has_conda_json))
    if selected is not None:
        return selected
    if mode == "wheel":
        raise ValueError("--conda-list-json is not supported in wheel mode")
    raise ValueError("--conda-list-json is required in conda mode")


def validate_key_prefix(key_prefix: str) -> str:
    if not key_prefix:
        raise ValueError("--key-prefix must be non-empty")
    if any(ch in key_prefix for ch in (",", "\n", "\r", " ", "\t")):
        raise ValueError(f"Invalid --key-prefix {key_prefix!r}: commas and whitespace are not allowed")
    return key_prefix


def parse_extras(raw_extras: Sequence[str]) -> tuple[tuple[str, str], ...]:
    parsed: dict[str, str] = {}
    for item in raw_extras:
        if "\n" in item or "\r" in item:
            raise ValueError(f"Invalid --extra {item!r}: newlines are not allowed")
        key, sep, value = item.partition("=")
        if sep != "=" or not key:
            raise ValueError(f"Invalid --extra {item!r}: expected KEY=VALUE")
        if key in parsed:
            raise ValueError(f"Duplicate --extra key: {key!r}")
        parsed[key] = value
    return tuple(sorted(parsed.items()))


def _parse_ls_tree_record(raw_record: bytes) -> tuple[str, str, str, str]:
    record = raw_record.decode("utf-8", errors="surrogateescape")
    meta, sep, rel_path = record.partition("\t")
    if sep != "\t" or not rel_path:
        raise RuntimeError(f"Unexpected git ls-tree record: {record!r}")
    parts = meta.split(" ")
    if len(parts) != 3:
        raise RuntimeError(f"Unexpected git ls-tree metadata: {meta!r}")
    file_mode, obj_type, obj_sha = parts
    return (rel_path, file_mode, obj_type, obj_sha)


def _find_missing_git_paths(git_paths: Sequence[str], matched_paths: set[str]) -> list[str]:
    missing: list[str] = []
    for raw_path in git_paths:
        norm = raw_path.rstrip("/")
        prefix = f"{norm}/"
        if norm not in matched_paths and not any(path.startswith(prefix) for path in matched_paths):
            missing.append(raw_path)
    return missing


def read_git_tree_entries(repo_root: Path, git_paths: Sequence[str]) -> list[tuple[str, str, str, str]]:
    cmd = ["git", "-c", "safe.directory=*", "-C", str(repo_root), "ls-tree", "-r", "-z", "HEAD", "--", *git_paths]
    proc = subprocess.run(cmd, capture_output=True, check=False)
    if proc.returncode != 0:
        stderr = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git ls-tree failed (rc={proc.returncode}): {stderr}")

    entries_by_path: dict[str, tuple[str, str, str, str]] = {}
    for raw_record in proc.stdout.split(b"\x00"):
        if not raw_record:
            continue
        entry = _parse_ls_tree_record(raw_record)
        entries_by_path[entry[0]] = entry

    if not entries_by_path:
        raise RuntimeError(f"git ls-tree returned no entries in {repo_root} for paths: {list(git_paths)}")

    missing = _find_missing_git_paths(git_paths, set(entries_by_path))
    if missing:
        raise RuntimeError(f"Configured git path(s) matched no entries in {repo_root}: {missing}")

    return [entries_by_path[path] for path in sorted(entries_by_path)]


def _parse_conda_package(idx: int, pkg: object, source: Path) -> tuple[str, str, str]:
    if not isinstance(pkg, dict):
        raise ValueError(f"Package entry {idx} in {source} is not an object")
    name = pkg.get("name")
    version = pkg.get("version")
    build_string = pkg.get("build_string") if "build_string" in pkg else pkg.get("build")
    if not isinstance(name, str) or not name:
        raise ValueError(f"Package entry {idx} missing valid 'name'")
    if not isinstance(version, str) or not version:
        raise ValueError(f"Package entry {idx} ({name}) missing valid 'version'")
    if not isinstance(build_string, str):
        raise ValueError(f"Package entry {idx} ({name}) missing valid 'build_string'")
    return (name, version, build_string)


def hash_conda_env(conda_list_json: Path) -> tuple[str, int]:
    if not conda_list_json.is_file():
        raise FileNotFoundError(f"Conda list JSON not found: {conda_list_json}")

    raw_data = json.loads(conda_list_json.read_text(encoding="utf-8"))
    if not isinstance(raw_data, list) or not raw_data:
        raise ValueError(f"Expected non-empty JSON package list in {conda_list_json}")

    packages = sorted(_parse_conda_package(idx, pkg, conda_list_json) for idx, pkg in enumerate(raw_data))
    payload = json.dumps(packages, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest(), len(packages)


def compute_cpp_hash(
    mode: str,
    key_prefix: str,
    extras: Sequence[str] = (),
    conda_list_json: Path | None = None,
    repo_root: Path = Path("."),
) -> HashResult:
    validate_key_prefix(key_prefix)
    variant, git_paths = select_git_paths(mode, conda_list_json is not None)
    parsed_extras = parse_extras(extras)
    entries = read_git_tree_entries(Path(repo_root), git_paths)

    tree_payload = json.dumps(entries, separators=(",", ":")).encode("utf-8")
    tree_hash = hashlib.sha256(tree_payload).hexdigest()
    submodule_count = sum(1 for _, file_mode, obj_type, _ in entries if file_mode == "160000" and obj_type == "commit")

    conda_env_hash: str | None = None
    conda_packages_count = 0
    if conda_list_json is not None:
        conda_env_hash, conda_packages_count = hash_conda_env(Path(conda_list_json))

    final_payload = {
        "version": 1,
        "mode": mode,
        "variant": variant,
        "tree_hash": tree_hash,
        "conda_env_hash": conda_env_hash,
        "extras": [[k, v] for k, v in parsed_extras],
    }
    cpp_hash = hashlib.sha256(
        json.dumps(final_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    cache_key = f"{key_prefix}-{cpp_hash[:32]}"

    return HashResult(
        mode=mode,
        variant=variant,
        tree_entries_count=len(entries),
        submodule_count=submodule_count,
        tree_hash=tree_hash,
        conda_env_hash=conda_env_hash,
        conda_packages_count=conda_packages_count,
        extras=parsed_extras,
        cpp_hash=cpp_hash,
        cache_key=cache_key,
    )


def write_github_output(output_path: Path, result: HashResult) -> None:
    lines = [f"cpp_hash={result.cpp_hash}"]
    if result.conda_env_hash is not None:
        lines.append(f"conda_env_hash={result.conda_env_hash}")
    lines.append(f"cache_key={result.cache_key}")
    with output_path.open("a", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")


def format_audit_summary(result: HashResult) -> str:
    lines = [
        f"Prebuilt cache key audit ({result.variant}):",
        f"  git_tree: {result.tree_entries_count} entries ({result.submodule_count} submodules) sha256={result.tree_hash[:16]}",
    ]
    if result.conda_env_hash is not None:
        lines.append(f"  conda_env: {result.conda_packages_count} packages sha256={result.conda_env_hash[:16]}")
    if result.extras:
        extras_summary = ", ".join(f"{k}={v}" for k, v in result.extras)
        lines.append(f"  extras: {extras_summary}")
    lines.append(f"  cpp_hash: {result.cpp_hash}")
    lines.append(f"  cache_key: {result.cache_key}")
    return "\n".join(lines)


def write_stamp(stamp_path: Path, expected_hash: str, commit: str, run_id: str) -> None:
    if not expected_hash or not commit or not run_id:
        raise ValueError("--expected-hash, --commit, and --run-id must be non-empty")
    stamp_path.parent.mkdir(parents=True, exist_ok=True)
    stamp = {
        "commit": commit,
        "cpp_hash": expected_hash,
        "run_id": run_id,
    }
    stamp_path.write_text(json.dumps(stamp, sort_keys=True) + "\n", encoding="utf-8")


def verify_stamp(stamp_path: Path, expected_hash: str) -> bool:
    if not expected_hash:
        raise ValueError("--expected-hash must be non-empty")
    if not stamp_path.is_file() or stamp_path.is_symlink():
        print(f"Pass-sentinel stamp not found: {stamp_path}", file=sys.stderr)
        return False
    try:
        data = json.loads(stamp_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"Invalid pass-sentinel stamp {stamp_path}: {exc}", file=sys.stderr)
        return False
    if not isinstance(data, dict):
        print(f"Invalid pass-sentinel stamp {stamp_path}: expected JSON object", file=sys.stderr)
        return False
    actual_hash = data.get("cpp_hash")
    if not isinstance(actual_hash, str) or actual_hash != expected_hash:
        print(
            f"Pass-sentinel stamp hash mismatch in {stamp_path}: "
            f"expected {expected_hash[:12]}, got {actual_hash!r}",
            file=sys.stderr,
        )
        return False
    print(
        f"Valid cpp-tests pass-sentinel hit (commit={data.get('commit')}, "
        f"run_id={data.get('run_id')}, cpp_hash={actual_hash[:12]})"
    )
    return True


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Compute deterministic C++/ABI cache key for prebuilt extensions.")
    parser.add_argument("--mode", choices=MODES, default=None, help="Cache key mode.")
    parser.add_argument("--key-prefix", default=None, help="Prefix for the emitted GitHub Actions cache key.")
    parser.add_argument(
        "--extra",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Additional ABI/configuration key=value pair to mix into the hash (repeatable).",
    )
    parser.add_argument(
        "--conda-list-json",
        type=Path,
        default=None,
        help="Path to JSON output of `micromamba list -n arcticdb --json`.",
    )
    parser.add_argument(
        "--github-output",
        type=Path,
        default=None,
        help="Optional path to $GITHUB_OUTPUT file to append outputs.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path("."),
        help="Git repository root directory (defaults to current working directory).",
    )
    stamp_group = parser.add_mutually_exclusive_group()
    stamp_group.add_argument(
        "--write-stamp",
        type=Path,
        default=None,
        help="Write a cpp-tests pass-sentinel JSON stamp to this path.",
    )
    stamp_group.add_argument(
        "--verify-stamp",
        type=Path,
        default=None,
        help="Verify a cpp-tests pass-sentinel JSON stamp at this path against --expected-hash.",
    )
    parser.add_argument(
        "--expected-hash",
        default=None,
        help="Expected cpp_hash value for --write-stamp or --verify-stamp.",
    )
    parser.add_argument(
        "--commit",
        default=None,
        help="Commit SHA recorded by --write-stamp.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Workflow run ID recorded by --write-stamp.",
    )
    return parser


def _validate_cli_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    has_hash_flags = any(
        flag is not None for flag in (args.mode, args.key_prefix, args.conda_list_json, args.github_output)
    ) or bool(args.extra)
    has_stamp_flags = any(flag is not None for flag in (args.expected_hash, args.commit, args.run_id))

    if args.write_stamp is not None:
        if has_hash_flags:
            parser.error("--write-stamp cannot be combined with hash computation flags")
        if not all((args.expected_hash, args.commit, args.run_id)):
            parser.error("--write-stamp requires non-empty --expected-hash, --commit, and --run-id")
        return

    if args.verify_stamp is not None:
        if has_hash_flags or any(flag is not None for flag in (args.commit, args.run_id)):
            parser.error("--verify-stamp only accepts --expected-hash")
        if not args.expected_hash:
            parser.error("--verify-stamp requires non-empty --expected-hash")
        return

    if has_stamp_flags:
        parser.error("--expected-hash, --commit, and --run-id require --write-stamp or --verify-stamp")
    if args.mode is None or args.key_prefix is None:
        parser.error("--mode and --key-prefix are required unless using --write-stamp or --verify-stamp")


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _validate_cli_args(parser, args)

    if args.write_stamp is not None:
        write_stamp(args.write_stamp, args.expected_hash, args.commit, args.run_id)
        return 0
    if args.verify_stamp is not None:
        return 0 if verify_stamp(args.verify_stamp, args.expected_hash) else 1

    result = compute_cpp_hash(
        mode=args.mode,
        key_prefix=args.key_prefix,
        extras=args.extra,
        conda_list_json=args.conda_list_json,
        repo_root=args.repo_root,
    )
    print(format_audit_summary(result))
    if args.github_output is not None:
        write_github_output(args.github_output, result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
