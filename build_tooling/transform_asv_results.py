"""
Copyright 2024 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import ast
import json
import math
import operator
import os
import subprocess
import sys
from argparse import ArgumentParser
from pathlib import Path

import pandas as pd
from arcticdb import Arctic
from arcticdb.storage_fixtures.s3 import real_s3_from_environment_variables
from numpy import inf, nan

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)
from summarize_asv_run import WorkerArtifact, discover_worker_artifacts, parse_expected_workers, write_summary

FLEET_MACHINE_NAME = "ArcticDB-Medium-Runner"
FLEET_ENV_NAME = "virtualenv-py3.11"
FLEET_PYTHON = "3.11"
_SPECIAL_FLOATS = {"nan": nan, "inf": inf}
_UNARY_OPS = {ast.USub: operator.neg, ast.UAdd: operator.pos}
_ASV_DF_COLUMNS = (
    "test_name",
    "results",
    "commit_hash",
    "env_name",
    "date",
    "params",
    "python",
    "requirements",
    "env_vars",
    "result_columns",
    "durations",
    "version",
)


def _eval_ast_node(node: ast.AST):
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name) and node.id in _SPECIAL_FLOATS:
        return _SPECIAL_FLOATS[node.id]
    if isinstance(node, ast.List):
        return list(map(_eval_ast_node, node.elts))
    if isinstance(node, ast.Tuple):
        return tuple(map(_eval_ast_node, node.elts))
    if isinstance(node, ast.Dict) and None not in node.keys:
        return dict(zip(map(_eval_ast_node, node.keys), map(_eval_ast_node, node.values), strict=True))
    if isinstance(node, ast.UnaryOp) and type(node.op) in _UNARY_OPS:
        val = _eval_ast_node(node.operand)
        if type(val) in (int, float):
            return _UNARY_OPS[type(node.op)](val)
    raise ValueError(f"Unsupported syntax in ASV literal: {type(node).__name__}")


def _parse_asv_literal(text: str):
    """Safely parse ASV stringified Python values that may contain nan/inf."""
    try:
        return ast.literal_eval(text)
    except ValueError:
        tree = ast.parse(text, mode="eval")
        return _eval_ast_node(tree.body)


def _merge_duration_dicts(dicts) -> dict:
    durations: dict = {}
    for worker_dur in dicts:
        for key, value in worker_dur.items():
            durations.setdefault(key, value)
    return durations


def _worker_durations(df: pd.DataFrame) -> list[tuple[str, dict]]:
    raw_entries = [
        (worker, _parse_asv_literal(durations_str))
        for worker, durations_str in df.groupby("worker", sort=False)["durations"].first().items()
    ]
    individual = [(w, d) for w, d in raw_entries if "," not in w]
    individual_workers = {w for w, _ in individual}
    seen_keys = {key for _, d in individual for key in d}

    result = list(individual)
    for worker, dur in raw_entries:
        if "," not in worker:
            continue
        if set(worker.split(",")) <= individual_workers:
            continue
        extra = {k: v for k, v in dur.items() if k not in seen_keys}
        if extra:
            result.append((worker, extra))
            seen_keys.update(extra)
    return result


def _merge_worker_durations(df: pd.DataFrame) -> dict:
    return _merge_duration_dicts(worker_dur for _, worker_dur in _worker_durations(df))


def setup_machine_folder(json_data, machine_path):
    machine_path.mkdir(parents=True, exist_ok=True)
    with open(machine_path / "machine.json", "w") as out:
        machine_data = dict(json_data["params"])
        machine_data["version"] = 1
        json.dump(machine_data, out, indent=4, default=str)


def ensure_benchmarks_json(json_path):
    json_path = Path(json_path)
    json_path.mkdir(parents=True, exist_ok=True)
    benchmarks_path = json_path / "benchmarks.json"
    if not benchmarks_path.exists():
        with open(benchmarks_path, "w") as out:
            json.dump({"version": 2}, out, indent=4)


def df_to_asv_json(results_df: pd.DataFrame, normalize_fleet: bool = True):
    """
        Convert the results dataframe to the format that asv expects

        Input:
            results_df: pd.DataFrame
            Example:
                                                test_name                                            results  ...                                          durations version
    0            basic_functions.BasicFunctions.time_read  [[0.8234815306001111, 1.685872498299932, 0.855...  ...  {'<build>': 515.5997927188873, '<setup_cache b...       2
    1      basic_functions.BasicFunctions.time_read_batch  [[0.2775141046000044, 0.597266279600126, 0.379...  ...  {'<build>': 515.5997927188873, '<setup_cache b...       2
    """
    new_df = results_df.copy()
    new_df["date"] = (pd.to_datetime(results_df["date"]).astype(int) // 1000000).astype(object)
    new_df["version"] = results_df["version"].astype(object)

    params = dict(_parse_asv_literal(new_df["params"].iloc[0]))
    env_name = new_df["env_name"].iloc[0]
    python_ver = new_df["python"].iloc[0]

    if "worker" in new_df.columns:
        durations = _merge_worker_durations(new_df)
        if normalize_fleet:
            params["machine"] = FLEET_MACHINE_NAME
            params["python"] = FLEET_PYTHON
            env_name = FLEET_ENV_NAME
            python_ver = FLEET_PYTHON
    else:
        durations = _parse_asv_literal(new_df["durations"].iloc[0])

    metadata = {
        "commit_hash": new_df["commit_hash"].iloc[0],
        "env_name": env_name,
        "date": new_df["date"].iloc[0],
        "params": params,
        "python": python_ver,
        "requirements": _parse_asv_literal(new_df["requirements"].iloc[0]),
        "env_vars": _parse_asv_literal(new_df["env_vars"].iloc[0]),
        "result_columns": _parse_asv_literal(new_df["result_columns"].iloc[0]),
        "durations": durations,
        "version": new_df["version"].iloc[0],
    }

    json_data = {**metadata, "results": {}}
    for _, row in new_df.iterrows():
        test_name = row["test_name"]
        res_data = _parse_asv_literal(row["results"])

        json_data["results"][test_name] = res_data

    return json_data


def asv_json_to_df(full_path: str, worker: str | None = None) -> pd.DataFrame:
    with open(full_path, "r") as f:
        data = json.load(f)

    raw_results = data.get("results") or {}
    if not raw_results:
        columns = list(_ASV_DF_COLUMNS) + (["worker"] if worker is not None else [])
        return pd.DataFrame(columns=columns)

    results_list = []
    for test_name, test_results in raw_results.items():
        flattened_data = pd.json_normalize({"test_name": test_name, "results": str(test_results)})
        flattened_data["commit_hash"] = data["commit_hash"]
        flattened_data["env_name"] = data["env_name"]
        flattened_data["date"] = data["date"]
        flattened_data["params"] = str(data["params"])
        flattened_data["python"] = data["python"]
        flattened_data["requirements"] = str(data["requirements"])
        flattened_data["env_vars"] = str(data["env_vars"])
        flattened_data["result_columns"] = str(data["result_columns"])
        flattened_data["durations"] = str(data["durations"])
        flattened_data["version"] = data["version"]
        results_list.append(flattened_data)

    results = pd.concat(results_list, ignore_index=True)
    results["date"] = pd.to_datetime(data["date"], unit="ms")
    if worker is not None:
        results["worker"] = worker
    return results


def _group_worker_artifacts(artifacts: list[WorkerArtifact]) -> dict[str, list[WorkerArtifact]]:
    grouped: dict[str, list[WorkerArtifact]] = {}
    seen: dict[tuple[str, str], Path] = {}
    for artifact in artifacts:
        short_commit = artifact.commit_hash[:8]
        key = (short_commit, artifact.worker)
        if key in seen:
            raise ValueError(
                f"Duplicate artifact for commit {short_commit} and worker {artifact.worker}: "
                f"{seen[key]} and {artifact.path}"
            )
        seen[key] = artifact.path
        grouped.setdefault(short_commit, []).append(artifact)
    return grouped


def _load_commit_worker_dfs(short_commit: str, items: list[WorkerArtifact]) -> tuple[list[pd.DataFrame], list[str]]:
    worker_dfs = []
    empty_workers = []
    for item in items:
        df = asv_json_to_df(str(item.path), worker=item.worker)
        if df.empty:
            empty_workers.append(item.worker)
        else:
            worker_dfs.append(df)
    return worker_dfs, empty_workers


def _report_incomplete_workers(
    short_commit: str,
    expected_workers: list[str] | None,
    present_workers: set[str],
    empty_workers: list[str],
) -> bool:
    missing = [w for w in expected_workers if w not in present_workers] if expected_workers else []
    if missing:
        print(f"Missing expected workers for commit {short_commit}: {', '.join(missing)}")
    if empty_workers:
        print(f"Workers with no benchmark results for commit {short_commit}: {', '.join(empty_workers)}")
    return bool(missing or empty_workers)


def _is_parametrized_result(res, result_idx: int, min_len: int) -> bool:
    return (
        isinstance(res, list) and len(res) >= min_len and isinstance(res[result_idx], list) and len(res[result_idx]) > 1
    )


def _is_null_shard(res, result_idx: int) -> bool:
    return res is None or (isinstance(res, list) and (not res or (len(res) > result_idx and res[result_idx] is None)))


def _validate_shard_columns(short_commit: str, test_name: str, result_columns: pd.Series) -> list[str]:
    ref_cols = _parse_asv_literal(result_columns.iloc[0])
    for col_str in result_columns.iloc[1:]:
        if _parse_asv_literal(col_str) != ref_cols:
            raise ValueError(f"Mismatched result_columns for sharded benchmark {test_name} on commit {short_commit}")
    for req_col in ("result", "params", "version"):
        if req_col not in ref_cols:
            raise ValueError(
                f"Missing required column {req_col!r} in result_columns for {test_name} on commit {short_commit}"
            )
    return ref_cols


def _validate_sharded_group(short_commit: str, test_name: str, group: pd.DataFrame) -> tuple[list, list, list]:
    parsed_rows = [_parse_asv_literal(r) for r in group["results"]]
    ref_cols = _validate_shard_columns(short_commit, test_name, group["result_columns"])
    result_idx = ref_cols.index("result")
    min_len = max(result_idx, ref_cols.index("params"), ref_cols.index("version")) + 1
    workers = group["worker"].tolist() if "worker" in group.columns else ["<unknown>"] * len(group)
    if not any(_is_parametrized_result(res, result_idx, min_len) for res in parsed_rows):
        raise ValueError(f"Duplicate benchmark test_name(s) for commit {short_commit}: {[test_name]}")
    for res, worker in zip(parsed_rows, workers, strict=True):
        if _is_null_shard(res, result_idx):
            raise ValueError(
                f"Incomplete/failed shard for {test_name} on commit {short_commit}: worker {worker} reported None"
            )
        if not _is_parametrized_result(res, result_idx, min_len):
            raise ValueError(f"Duplicate benchmark test_name(s) for commit {short_commit}: {[test_name]}")
    return parsed_rows, ref_cols, workers


def _is_nan_value(val) -> bool:
    return isinstance(val, float) and math.isnan(val)


def _record_shard_combos(
    short_commit: str,
    test_name: str,
    row_idx: int,
    worker: str,
    values: list,
    workers: list[str],
    combo_owner: dict[int, int],
) -> None:
    for combo_idx, val in enumerate(values):
        if _is_nan_value(val):
            continue
        if combo_idx in combo_owner:
            prev_worker = workers[combo_owner[combo_idx]]
            raise ValueError(
                f"Duplicate benchmark param combo {combo_idx} for {test_name} on commit {short_commit}: "
                f"{prev_worker} and {worker}"
            )
        combo_owner[combo_idx] = row_idx


def _validate_sharded_metadata_and_combos(
    short_commit: str, test_name: str, parsed_rows: list, workers: list[str], ref_cols: list[str]
) -> dict[int, int]:
    result_idx = ref_cols.index("result")
    params_idx = ref_cols.index("params")
    version_idx = ref_cols.index("version")
    ref_len = len(parsed_rows[0][result_idx])
    ref_params = parsed_rows[0][params_idx]
    ref_version = parsed_rows[0][version_idx]
    combo_owner: dict[int, int] = {}
    for row_idx, (res, worker) in enumerate(zip(parsed_rows, workers, strict=True)):
        if len(res[result_idx]) != ref_len:
            raise ValueError(f"Mismatched result length for sharded benchmark {test_name} on commit {short_commit}")
        if res[params_idx] != ref_params:
            raise ValueError(f"Mismatched params for sharded benchmark {test_name} on commit {short_commit}")
        if res[version_idx] != ref_version:
            raise ValueError(f"Mismatched version for sharded benchmark {test_name} on commit {short_commit}")
        _record_shard_combos(short_commit, test_name, row_idx, worker, res[result_idx], workers, combo_owner)
    return combo_owner


def _merge_combo_list_column(
    parsed_rows: list,
    col_idx: int,
    n_combos: int,
    combo_owner: dict[int, int],
    *,
    default_val=None,
    collapse_all_none: bool = False,
) -> list | None:
    merged = [default_val] * n_combos
    for combo_idx, owner in combo_owner.items():
        owner_row = parsed_rows[owner]
        if len(owner_row) > col_idx and isinstance(owner_row[col_idx], list):
            merged[combo_idx] = owner_row[col_idx][combo_idx]
    if collapse_all_none and all(v is None for v in merged):
        return None
    return merged


_SHARDED_SCALAR_AGGREGATORS = {"started_at": min, "duration": sum}


def _merge_sharded_column(
    parsed_rows: list,
    ref_cols: list[str],
    col_idx: int,
    n_combos: int,
    combo_owner: dict[int, int],
    *,
    short_commit: str,
    test_name: str,
):
    col_name = ref_cols[col_idx] if col_idx < len(ref_cols) else None
    if col_name == "result":
        return _merge_combo_list_column(parsed_rows, col_idx, n_combos, combo_owner, default_val=nan)
    if col_name in ("params", "version"):
        return parsed_rows[0][col_idx]
    present = [res[col_idx] for res in parsed_rows if len(res) > col_idx and res[col_idx] is not None]
    if not present:
        return None
    if col_name in _SHARDED_SCALAR_AGGREGATORS:
        return _SHARDED_SCALAR_AGGREGATORS[col_name](present)
    if any(isinstance(val, list) for val in present):
        if not all(isinstance(val, list) and len(val) == n_combos for val in present):
            raise ValueError(
                f"Mismatched list length for column {col_name!r} in sharded benchmark {test_name} on commit {short_commit}"
            )
        return _merge_combo_list_column(parsed_rows, col_idx, n_combos, combo_owner, collapse_all_none=True)
    return present[0]


def _merge_sharded_durations(group: pd.DataFrame) -> dict:
    return _merge_duration_dicts(_parse_asv_literal(dur_str) for dur_str in group["durations"])


def _merge_sharded_test_rows(short_commit: str, test_name: str, group: pd.DataFrame) -> dict:
    parsed_rows, ref_cols, workers = _validate_sharded_group(short_commit, test_name, group)
    combo_owner = _validate_sharded_metadata_and_combos(short_commit, test_name, parsed_rows, workers, ref_cols)
    n_combos = len(parsed_rows[0][ref_cols.index("result")])
    max_len = max(len(res) for res in parsed_rows)
    merged_res = [
        _merge_sharded_column(
            parsed_rows,
            ref_cols,
            col_idx,
            n_combos,
            combo_owner,
            short_commit=short_commit,
            test_name=test_name,
        )
        for col_idx in range(max_len)
    ]
    while merged_res and merged_res[-1] is None:
        merged_res.pop()

    merged_row = group.iloc[0].to_dict()
    merged_row["results"] = str(merged_res)
    merged_row["durations"] = str(_merge_sharded_durations(group))
    if "worker" in group.columns:
        merged_row["worker"] = ",".join(sorted(set(workers)))
    return merged_row


def _find_incomplete_param_rows(merged_df: pd.DataFrame) -> list[str]:
    incomplete = []
    for _, row in merged_df.iterrows():
        ref_cols = _parse_asv_literal(row["result_columns"])
        result_idx = ref_cols.index("result") if "result" in ref_cols else 0
        res = _parse_asv_literal(row["results"])
        if (
            isinstance(res, list)
            and len(res) > result_idx
            and isinstance(res[result_idx], list)
            and any(v is None for v in res[result_idx])
        ):
            incomplete.append(row["test_name"])
    return incomplete


def _merge_and_validate_worker_dfs(short_commit: str, worker_dfs: list[pd.DataFrame]) -> pd.DataFrame:
    merged_df = pd.concat(worker_dfs, ignore_index=True)
    dup_mask = merged_df["test_name"].duplicated(keep=False)
    if not dup_mask.any():
        return merged_df
    unique_df = merged_df.loc[~dup_mask]
    merged_rows = [
        _merge_sharded_test_rows(short_commit, test_name, group)
        for test_name, group in merged_df.loc[dup_mask].groupby("test_name", sort=False)
    ]
    return pd.concat([unique_df, pd.DataFrame(merged_rows)], ignore_index=True)


def save_worker_artifacts(lib, artifacts_dir, expected_workers=None, require_all_workers: bool = False) -> int:
    artifacts = discover_worker_artifacts(artifacts_dir)
    if not artifacts:
        print(f"No worker artifacts found in {artifacts_dir}")
        return 1

    has_issues = False
    grouped = _group_worker_artifacts(artifacts)
    for short_commit, items in grouped.items():
        worker_dfs, empty_workers = _load_commit_worker_dfs(short_commit, items)
        incomplete = _report_incomplete_workers(
            short_commit, expected_workers, {item.worker for item in items}, empty_workers
        )
        has_issues = has_issues or incomplete

        if require_all_workers and incomplete:
            print(f"Skipping save for commit {short_commit} because --require-all-workers is set")
            continue
        if not worker_dfs:
            print(f"Skipping save for commit {short_commit}: no benchmark rows reported")
            continue

        merged_df = _merge_and_validate_worker_dfs(short_commit, worker_dfs)
        if require_all_workers:
            incomplete_tests = _find_incomplete_param_rows(merged_df)
            if incomplete_tests:
                has_issues = True
                print(
                    f"Incomplete/failed parameterized benchmark(s) for commit {short_commit}: "
                    f"{', '.join(incomplete_tests)}"
                )
                print(f"Skipping save for commit {short_commit} because --require-all-workers is set")
                continue
        print(f"Saving {short_commit} ({len(merged_df)} rows from {len(worker_dfs)} workers)")
        lib.write(short_commit, merged_df)

    return 1 if has_issues else 0


def get_results_lib(arcticdb_client_override, arcticdb_library):
    if arcticdb_client_override:
        ac = Arctic(arcticdb_client_override)
    else:
        factory = real_s3_from_environment_variables(shared_path=True)
        factory.default_prefix = "asv_results"
        ac = factory.create_fixture().create_arctic()

    lib = ac.get_library(arcticdb_library, create_if_missing=True)
    return lib


def save_asv_results(lib, json_path):
    for file_path in json_path.glob("**/*.json"):
        if "benchmark" in file_path.name or "machine" in file_path.name:
            continue
        full_path = str(file_path)
        commit_hash = file_path.name.split("-")[0]
        print(f"Processing {full_path}")
        df = asv_json_to_df(full_path)
        lib.write(commit_hash, df)


def _extract_asv_results_for_commit(lib, json_path, short_commit):
    print(f"Processing {short_commit}...")
    results_df = lib.read(short_commit).data
    json_data = df_to_asv_json(results_df)
    full_json_path = get_result_json_path(json_path, short_commit, json_data)

    print(f"Writing {full_json_path}...")
    with open(full_json_path, "w") as out:
        json.dump(json_data, out, indent=4, default=str)


def extract_asv_results(lib, json_path):
    json_path = Path(json_path)
    syms = lib.list_symbols()
    for sym in syms:
        _extract_asv_results_for_commit(lib, json_path, sym)
    ensure_benchmarks_json(json_path)


def extract_commit_result(lib, json_path, short_commit):
    json_path = Path(json_path)
    assert lib.has_symbol(short_commit), f"Results for hash {short_commit} not found in {lib}"
    _extract_asv_results_for_commit(lib, json_path, short_commit)
    ensure_benchmarks_json(json_path)


def extract_most_recent_result(lib, json_path) -> int:
    """Look up the 'most recent' ASV results from master and save them as JSON in the given path.

    Fails if we do not have a recent result in the database.

    Write a file "master_commit_hash.txt" containing the commit hash found in the ASV database.

    Returns an integer to be interpreted as an exit code.
    """
    subprocess.run(["git", "fetch", "origin", "master"])
    # "committer" time of the master commit
    master_date_iso = subprocess.run(
        ["git", "log", "-1", "--format=%ci", "origin/master"], capture_output=True, text=True
    )
    master_date_pd = pd.Timestamp(master_date_iso.stdout.strip())
    print(f"origin/master - last commit was at {master_date_pd}")

    n = 0
    # maximum number of master commits to look through
    max_lookback = 50

    # Maximum age of results stored in the ASV database
    # We run benchmarks on master nightly, so 2 days should be plenty for the master results to become available
    max_cached_result_age = pd.Timedelta(days=2)
    now = pd.Timestamp.now()

    # Scan back over master commits origin/master~N until either:
    # - We find one in the ASV database
    # - We do not find any results in the ASV database that are more recent than max_cached_result_age old
    while n < max_lookback:
        master_commit_hash = subprocess.run(["git", "rev-parse", f"origin/master~{n}"], capture_output=True, text=True)
        commit = master_commit_hash.stdout.strip()
        short_commit = commit[:8]
        stored_commit_iso = subprocess.run(
            ["git", "log", "-1", "--format=%ci", f"origin/master~{n}"], capture_output=True, text=True
        )
        stored_commit_ts = pd.Timestamp(stored_commit_iso.stdout.strip())

        print(
            f"Looking up commit {short_commit} from time {stored_commit_ts} in ASV database. This is {master_date_pd - stored_commit_ts} older than origin/master"
        )

        if lib.has_symbol(short_commit):
            cache_update_ts = pd.Timestamp(lib.read(short_commit).timestamp)
            print(
                f"Found ASV results for master~{n} committed at {stored_commit_ts} ASV results recorded at {cache_update_ts}"
            )
            if now - cache_update_ts > max_cached_result_age:
                print(
                    f"ASV results for commit {short_commit} have not been updated since {cache_update_ts}, not using them"
                )
                return 1

            _extract_asv_results_for_commit(lib, json_path, short_commit)
            ensure_benchmarks_json(json_path)
            with open("master_commit_hash.txt", "w") as f:
                f.write(short_commit)
            return 0
        else:
            print(f"ASV results for {short_commit} from time {stored_commit_ts} not found")

        n += 1
    else:
        print(f"No ASV results for master found for last {max_lookback} commits!")
        return 1


def extract_time(r):
    """r looks like the "results" mentioned in the docstring of analyze_asv_results.

    ASV drops trailing fields (including "duration" at index 4) for benchmarks that did not produce a result, e.g.
    because setup_cache failed, so the list can be shorter than expected.
    """
    as_list = _parse_asv_literal(r)
    if as_list is None or len(as_list) <= 4:
        return nan
    return as_list[4]


def _build_analysis_tables(benchmark_results: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    has_worker = "worker" in benchmark_results.columns
    cols = ["worker", "test_name", "results", "durations"] if has_worker else ["test_name", "results", "durations"]
    df = benchmark_results[cols].copy()
    df["Duration (s)"] = df.results.map(extract_time)

    if has_worker:
        cache_rows = [
            {"Worker": worker, "Step": f"`{step}`", "Duration (s)": duration}
            for worker, worker_dur in _worker_durations(df)
            for step, duration in worker_dur.items()
        ]
        cache_setup_df = pd.DataFrame(cache_rows, columns=["Worker", "Step", "Duration (s)"])
        bench_df = df[["worker", "test_name", "Duration (s)"]].rename(columns={"worker": "Worker"})
        bench_df["test_name"] = bench_df["test_name"].map(lambda name: f"`{name}`")
    else:
        cache_setup_dict = _parse_asv_literal(df["durations"].iloc[0])
        cache_setup_df = pd.DataFrame.from_dict(cache_setup_dict, orient="index", columns=["Duration (s)"])
        cache_setup_df = cache_setup_df.reset_index().rename(columns={"index": "Step"})
        bench_df = df[["test_name", "Duration (s)"]]

    cache_setup_df = cache_setup_df.sort_values(by="Duration (s)", ascending=False)
    bench_df = bench_df.sort_values(by="Duration (s)", ascending=False)
    return cache_setup_df, bench_df


def analyze_asv_results(lib, hash):
    """This function is designed to analyze the performance of our ASV benchmarks, so we can keep their runtime under control.

    TODO We could also track these results inside ASV itself.

    You can test this function against our real results database by running with,

    python transform_asv_results.py \
--mode=analyze --arcticdb_client_override="s3://s3.eu-west-1.amazonaws.com:arcticdb-ci-benchmark-results?aws_auth=true&path_prefix=asv_results" --hash=abaaa08b

    or using the "analyze ASV results" run configuration stored in .idea/.
    """
    assert lib.has_symbol(hash), f"Results for hash {hash} not found in {lib}"
    benchmark_results = lib.read(hash).data
    assert benchmark_results.shape > (0, 0)
    cache_setup_df, bench_df = _build_analysis_tables(benchmark_results)

    cache_setup_time = cache_setup_df["Duration (s)"].sum() / 60
    benchmarks_run_time = bench_df["Duration (s)"].sum() / 60

    summary_content = [
        "### Time spent outside of benchmarks (excluding build)\n",
        cache_setup_df.to_markdown(index=False),
        "\n### Time spent in benchmarks\n",
        bench_df.to_markdown(index=False),
        "\n### Summary\n",
        f"* **Total time outside benchmarks (mins):** {cache_setup_time:.2f}",
        f"* **Total time running benchmarks (mins):** {benchmarks_run_time:.2f}",
    ]

    final_output = "\n".join(summary_content)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        print("Check the workflow Summary page for a report on the time spent running ASV benchmarks.")
    write_summary(final_output + "\n")


def get_result_json_path(json_path, sym, json_data):
    env_name = json_data["env_name"]
    machine = json_data["params"]["machine"]
    machine_path = json_path / machine
    if not machine_path.exists():
        setup_machine_folder(json_data, machine_path)

    result_json_name = f"{sym}-{env_name}.json"
    full_json_path = json_path / machine / result_json_name
    return full_json_path


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument(
        "--results_path",
        help="Path to the asv json files",
        default="python/.asv/results",
    )
    parser.add_argument(
        "--arcticdb_client_override",
        help="Override the path to the arcticdb client to use for writing the results, used for testing",
        default=None,
    )
    parser.add_argument(
        "--arcticdb_library",
        help="Override the name of the library to use for writing the results, used for testing/getting results for branches other than master",
        default="asv_results",
    )
    parser.add_argument(
        "--hash",
        help="Used for 'analyze' and 'extract-commit' modes. The 8 character (git rev-parse --short=8 REF) hash of the commit.",
        default=None,
    )
    parser.add_argument(
        "--expected-workers",
        help="Optional comma-separated list of expected worker names for 'save-artifacts' mode.",
        default=None,
    )
    parser.add_argument(
        "--require-all-workers",
        action="store_true",
        help="In 'save-artifacts' mode, skip writing a commit if any expected worker is missing or empty.",
    )
    parser.add_argument(
        "--mode",
        help="Mode to run the script in: 'save', 'save-artifacts', 'extract', 'extract-commit', 'extract-recent' or 'analyze'. Analyze generates a report about the time taken to run benchmarks, to help us to keep the CI at a reasonable speed.",
    )

    args = parser.parse_args()
    json_path = Path(args.results_path)
    results_lib = get_results_lib(args.arcticdb_client_override, args.arcticdb_library)

    if args.mode == "save":
        save_asv_results(results_lib, json_path)
    elif args.mode == "save-artifacts":
        sys.exit(
            save_worker_artifacts(
                results_lib,
                json_path,
                parse_expected_workers(args.expected_workers),
                require_all_workers=args.require_all_workers,
            )
        )
    elif args.mode == "extract":
        extract_asv_results(results_lib, json_path)
    elif args.mode == "extract-commit":
        assert args.hash, "--hash must be present for the extract-commit mode"
        extract_commit_result(results_lib, json_path, args.hash)
    elif args.mode == "extract-recent":
        sys.exit(extract_most_recent_result(results_lib, json_path))
    elif args.mode == "analyze":
        assert args.hash, "--hash must be present for the analyze mode"
        analyze_asv_results(results_lib, args.hash)
    else:
        raise ValueError(
            f"Invalid mode {args.mode}, must be 'save', 'save-artifacts', 'extract', 'extract-commit', 'extract-recent' or 'analyze'"
        )
