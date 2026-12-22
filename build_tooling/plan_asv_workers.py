"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, replace
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError as exc:
    try:
        import tomli as tomllib
    except ModuleNotFoundError:
        raise RuntimeError("plan_asv_workers.py requires Python >= 3.11 (or tomli)") from exc

RELEASE_TAG = re.compile(r"^v(\d+)\.(\d+)\.(\d+)\Z")
FULL_SHA = re.compile(r"^[0-9a-fA-F]{40}\Z")
WORKER_NAME = re.compile(r"^[A-Za-z0-9_.-]+\Z")
INSTANCE_TYPE = re.compile(r"^[a-z][a-z0-9-]*\.[a-z0-9-]+\Z")
# Older tags require deprecated NumPy versions that do not build in the benchmark environment.
OLDEST_TAG = (5, 3, 0)
STORAGES = ("LMDB", "REAL", "ALL")
# Regex-excluded Storage enum reprs per single-storage run mode (matches asv `f"{name}({', '.join(params)})"`).
STORAGE_EXCLUDED_REPR = {
    "LMDB": "<Storage.AMAZON: 1>",
    "REAL": "<Storage.LMDB: 2>",
}
MARKET_TYPES = ("spot", "on-demand")
DEFAULT_INSTANCE_TYPE = "m6i.4xlarge"
DEFAULT_MARKET_TYPE = "spot"
TOP_LEVEL_FIELDS = {"worker"}
WORKER_FIELDS = {"name", "suite", "real", "runs_on", "instance_type", "ec2"}
EC2_FIELDS = {"instance_type", "market_type"}
MAX_MATRIX_JOBS = 256
DISALLOWED_OS_TOKENS = {"windows", "macos"}
FOREIGN_ARCH_TOKENS = {"arm", "arm64", "aarch64"}
ARM_INSTANCE_PREFIXES = ("m6g.", "m7g.", "c6g.", "c7g.", "r6g.", "r7g.", "t4g.", "a1.", "g5g.")


class PlanError(Exception):
    """Invalid workers config, commit selection, storage mode, or matrix plan."""


def _validate_regex(pattern: str, label: str) -> None:
    try:
        re.compile(pattern)
    except re.error as exc:
        raise PlanError(f"{label} is not a valid regex ({pattern!r}): {exc}") from exc


def _validate_instance_type(name: str, instance_type: str) -> None:
    if not INSTANCE_TYPE.fullmatch(instance_type):
        raise PlanError(f"worker {name!r} has invalid EC2 instance_type {instance_type!r}")
    if instance_type.startswith(ARM_INSTANCE_PREFIXES):
        raise PlanError(
            f"worker {name!r} uses unsupported ARM/Graviton instance_type {instance_type!r} (AMI is x86_64)"
        )


def _validate_runs_on(name: str, runs_on: str) -> None:
    if not runs_on:
        return
    label = runs_on.strip().lower()
    tokens = set(re.split(r"[^a-z0-9]+", label))
    if tokens & DISALLOWED_OS_TOKENS:
        raise PlanError(f"worker {name!r} uses unsupported non-Linux runs_on label {runs_on!r}")
    foreign = sorted(tokens & FOREIGN_ARCH_TOKENS)
    if foreign:
        raise PlanError(f"worker {name!r} runs_on {runs_on!r} uses unsupported arch ({', '.join(foreign)})")


@dataclass(frozen=True)
class WorkerSpec:
    name: str
    suite: str
    instance_type: str = DEFAULT_INSTANCE_TYPE
    real: bool = True
    runs_on: str = ""
    market_type: str = DEFAULT_MARKET_TYPE

    def __post_init__(self) -> None:
        if not WORKER_NAME.fullmatch(self.name):
            raise PlanError(f"worker name {self.name!r} must match {WORKER_NAME.pattern}")
        if not self.suite or not self.suite.strip():
            raise PlanError(f"worker {self.name!r} has no suite")
        _validate_regex(self.suite, f"worker {self.name!r} suite")
        runs_on = self.runs_on.strip()
        if runs_on:
            _validate_runs_on(self.name, runs_on)
            object.__setattr__(self, "runs_on", runs_on)
            object.__setattr__(self, "instance_type", runs_on)
            object.__setattr__(self, "market_type", "")
            return
        object.__setattr__(self, "runs_on", "")
        _validate_instance_type(self.name, self.instance_type)
        if self.market_type not in MARKET_TYPES:
            raise PlanError(
                f"worker {self.name!r} has invalid market_type {self.market_type!r}; "
                f"expected one of {', '.join(MARKET_TYPES)}"
            )

    @property
    def managed(self) -> bool:
        return bool(self.runs_on)


def _text(table: dict, field: str, where: str, default: str | None = None) -> str:
    value = table.get(field, default)
    if value is None:
        raise PlanError(f"{where} has no {field}")
    if not isinstance(value, str) or not value.strip():
        raise PlanError(f"{where} has a {field} that is not a non-empty string: {value!r}")
    return value.strip()


def _optional_text(table: dict, field: str, where: str) -> str:
    return _text(table, field, where) if field in table else ""


def _validate_location_conflicts(runs_on: str, inline: str, ec2: object, where: str) -> None:
    has_ec2 = ec2 is not None
    if has_ec2 and not isinstance(ec2, dict):
        raise PlanError(f"{where} has an ec2 value that is not a table: {ec2!r}")
    if has_ec2 and inline:
        raise PlanError(f"{where} specifies instance_type both at top level and in ec2")
    if runs_on and (has_ec2 or bool(inline)):
        raise PlanError(f"{where} specifies runs_on together with EC2 settings")


def _parse_ec2(ec2: dict, where: str) -> tuple[str, str]:
    unknown = sorted(set(ec2) - EC2_FIELDS)
    if unknown:
        raise PlanError(f"{where} ec2 table has unknown keys: {', '.join(unknown)}")
    market = _text(ec2, "market_type", where, default=DEFAULT_MARKET_TYPE)
    if market not in MARKET_TYPES:
        raise PlanError(f"{where} has invalid market_type {market!r}; expected one of {', '.join(MARKET_TYPES)}")
    return _text(ec2, "instance_type", where, default=DEFAULT_INSTANCE_TYPE), market


def _parse_location(table: dict, where: str) -> tuple[str, str, str]:
    runs_on = _optional_text(table, "runs_on", where)
    inline = _optional_text(table, "instance_type", where)
    ec2 = table.get("ec2")
    _validate_location_conflicts(runs_on, inline, ec2, where)
    if runs_on:
        return runs_on, runs_on, ""
    if ec2 is None:
        return "", inline or DEFAULT_INSTANCE_TYPE, DEFAULT_MARKET_TYPE
    instance_type, market = _parse_ec2(ec2, where)
    return "", instance_type, market


def _parse_worker(table: object, pos: int, path: Path, seen: set[str]) -> WorkerSpec:
    if not isinstance(table, dict):
        raise PlanError(f"worker #{pos} is not a TOML table")
    raw_name = table.get("name")
    where = f"worker {raw_name!r}" if isinstance(raw_name, str) else f"worker #{pos}"
    unknown = sorted(set(table) - WORKER_FIELDS)
    if unknown:
        raise PlanError(f"{where} has unknown keys: {', '.join(unknown)}")
    if isinstance(raw_name, str) and ("\n" in raw_name or "\r" in raw_name):
        raise PlanError(f"{where} has a name containing newline characters: {raw_name!r}")
    name = _text(table, "name", where)
    if name in seen:
        raise PlanError(f"{path} declares worker {name!r} more than once")
    seen.add(name)
    real = table.get("real", True)
    if not isinstance(real, bool):
        raise PlanError(f"{where} has a real flag that is not a boolean: {real!r}")
    runs_on, instance_type, market_type = _parse_location(table, where)
    return WorkerSpec(name, _text(table, "suite", where), instance_type, real, runs_on, market_type)


def load_workers(path: Path) -> list[WorkerSpec]:
    """Load and validate [[worker]] entries from a workers.toml file."""
    path = Path(path)
    try:
        document = tomllib.loads(path.read_text())
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise PlanError(f"cannot load {path}: {exc}") from exc
    unknown = sorted(set(document) - TOP_LEVEL_FIELDS)
    if unknown:
        raise PlanError(f"{path} has unknown top-level keys: {', '.join(unknown)}")
    tables = document.get("worker")
    if not tables or not isinstance(tables, list):
        raise PlanError(f"{path} declares no workers")
    seen: set[str] = set()
    return [_parse_worker(table, pos, path, seen) for pos, table in enumerate(tables, start=1)]


def _git(repo: Path, *args: str, allow_empty: bool = False) -> str:
    res = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
    if res.returncode != 0 or (not allow_empty and not res.stdout.strip()):
        raise PlanError(f"git {' '.join(args)} failed in {repo}: {res.stderr.strip() or 'empty output'}")
    return res.stdout.strip()


def _tag_version(tag: str) -> tuple[int, int, int] | None:
    match = RELEASE_TAG.match(tag)
    if match is None:
        return None
    version = (int(match.group(1)), int(match.group(2)), int(match.group(3)))
    return version if version >= OLDEST_TAG else None


def _release_tags(repo: Path) -> list[str]:
    raw_tags = _git(repo, "tag", "--list", allow_empty=True).splitlines()
    parsed = [(ver, tag) for raw in raw_tags if (ver := _tag_version(tag := raw.strip())) is not None]
    parsed.sort(key=lambda item: item[0])
    return [tag for _, tag in parsed]


def _resolve_single_commit(repo: Path, ref: str) -> str:
    candidate = ref.lower() if FULL_SHA.fullmatch(ref) else ref
    return _git(repo, "rev-parse", "--verify", f"{candidate}^{{commit}}")


def resolve_commits(repo: Path, *, commit: str | None = None, all_tags: bool = False) -> list[str]:
    """Resolve target commits to full 40-char SHAs: HEAD, --commit, or --all-tags (>= v5.3.0)."""
    repo = Path(repo)
    if commit and all_tags:
        raise PlanError("specify either --commit or --all-tags, not both")
    if commit:
        return [_resolve_single_commit(repo, commit.strip())]
    if not all_tags:
        return [_git(repo, "rev-parse", "HEAD")]
    return [_git(repo, "rev-list", "-n", "1", tag) for tag in _release_tags(repo)]


def _normalize_storage(storage: str | None) -> str | None:
    if not storage or not storage.strip():
        return None
    named = storage.strip().upper()
    if named not in STORAGES:
        raise PlanError(f"{storage!r} is not a valid storage; expected one of {', '.join(STORAGES)}")
    return named


def _apply_storage_exclusion(suite: str, storage: str | None, label: str) -> str:
    excluded = STORAGE_EXCLUDED_REPR.get(storage or "")
    if excluded is None:
        return suite
    escaped = excluded.replace(".", r"\.")
    if excluded in suite or escaped in suite:
        return suite
    wrapped = f"^(?!.*{escaped}).*(?:{suite})"
    _validate_regex(wrapped, label)
    return wrapped


def _filter_workers_for_storage(workers: list[WorkerSpec], storage: str | None) -> list[WorkerSpec]:
    named = _normalize_storage(storage)
    if named != "REAL":
        return workers
    selected = [w for w in workers if w.real]
    if not selected:
        raise PlanError("storage REAL leaves no workers (all marked real = false)")
    return selected


def _matrix_entry(worker: WorkerSpec, commit: str) -> dict:
    is_spot = not worker.managed and worker.market_type == "spot"
    return {
        "worker": worker.name,
        "suite": worker.suite,
        "commit": commit,
        "instance_type": worker.runs_on if worker.managed else worker.instance_type,
        "runs_on": worker.runs_on,
        "market_type": "spot" if is_spot else "",
    }


def plan_matrix(
    workers: list[WorkerSpec], *, commits: list[str], suite_overwrite: str | None = None, storage: str | None = None
) -> list[dict]:
    """Build a commit-major GitHub Actions matrix from workers and commits.

    When ``suite_overwrite`` is non-empty, the matrix collapses to a single
    worker borrowing ``selection[0]`` with its suite replaced by the validated
    regex.
    """
    if not workers:
        raise PlanError("cannot plan a matrix with no workers")
    named_storage = _normalize_storage(storage)
    selection = _filter_workers_for_storage(workers, named_storage)
    if suite_overwrite and suite_overwrite.strip():
        overwrite = suite_overwrite.strip()
        _validate_regex(overwrite, "suite_overwrite")
        selection = [replace(selection[0], suite=overwrite)]
    else:
        selection = [
            replace(
                worker, suite=_apply_storage_exclusion(worker.suite, named_storage, f"worker {worker.name!r} suite")
            )
            for worker in selection
        ]
    matrix = [_matrix_entry(worker, commit) for commit in commits for worker in selection]
    if len(matrix) > MAX_MATRIX_JOBS:
        raise PlanError(f"planned matrix has {len(matrix)} jobs, exceeding GitHub's {MAX_MATRIX_JOBS}-job cap")
    return matrix


def _emit(env_key: str, text: str) -> None:
    if path := os.environ.get(env_key):
        with open(path, "a") as fh:
            fh.write(text)
    else:
        print(text, end="")


def _md_cell(value: object) -> str:
    return str(value).replace("\r", " ").replace("\n", " ").replace("|", "\\|").replace("`", "\\`")


def _format_summary(matrix: list[dict]) -> str:
    header = ["| Worker | Instance / Label | Market | Commit | Suite |", "| --- | --- | --- | --- | --- |"]
    rows = [
        f"| `{_md_cell(e['worker'])}` | `{_md_cell(e['instance_type'])}` | "
        f"{_md_cell(e['market_type'] or ('managed' if e['runs_on'] else 'on-demand'))} | "
        f"`{_md_cell(e['commit'][:8])}` | `{_md_cell(e['suite'])}` |"
        for e in matrix
    ]
    return "\n".join([*header, *rows]) + "\n"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Plan parallel ASV benchmark matrix jobs.")
    parser.add_argument("--config", type=Path, default=Path("python/benchmarks/workers.toml"))
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--storage", default="LMDB")
    parser.add_argument("--suite-overwrite", default="")
    parser.add_argument("--commit", default="")
    parser.add_argument("--all-tags", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        workers = load_workers(args.config)
        commits = resolve_commits(args.repo, commit=args.commit.strip() or None, all_tags=args.all_tags)
        if not commits:
            raise PlanError("no commits resolved for benchmark matrix")
        matrix = plan_matrix(workers, commits=commits, suite_overwrite=args.suite_overwrite, storage=args.storage)
    except PlanError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    unique_workers = list(dict.fromkeys(e["worker"] for e in matrix))
    _emit(
        "GITHUB_OUTPUT",
        f"matrix={json.dumps(matrix, separators=(',', ':'))}\n"
        f"commit={commits[0]}\n"
        f"workers={','.join(unique_workers)}\n",
    )
    _emit("GITHUB_STEP_SUMMARY", _format_summary(matrix))
    return 0


if __name__ == "__main__":
    sys.exit(main())
