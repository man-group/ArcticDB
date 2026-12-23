"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import itertools
import json
import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

import plan_asv_workers as paw

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKERS_TOML = REPO_ROOT / "python" / "benchmarks" / "workers.toml"
BENCHMARKS_JSON = REPO_ROOT / "python" / ".asv" / "results" / "benchmarks.json"
EC2_WORKFLOW = REPO_ROOT / ".github" / "workflows" / "ec2_runner_jobs.yml"
SHA_A = "a" * 40
SHA_B = "b" * 40


def _git(repo: Path, *args: str) -> str:
    env = {**os.environ, "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
    return subprocess.run(
        ["git", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    ).stdout.strip()


def _init_repo_with_tags(
    tmp_path: Path, tags: tuple[str, ...] = ("v5.2.9", "v5.3.0", "v6.0.0rc1", "5.4.0", "v6.1.0")
) -> tuple[Path, dict[str, str]]:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    shas: dict[str, str] = {}
    for idx, tag in enumerate(tags):
        (repo / "file.txt").write_text(f"{idx}\n")
        _git(repo, "add", "file.txt")
        _git(repo, "commit", "-m", tag)
        _git(repo, "tag", tag)
        shas[tag] = _git(repo, "rev-parse", "HEAD")
    return repo, shas


def _write_toml(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "workers.toml"
    path.write_text(body)
    return path


def test_load_workers_supports_all_three_location_spellings(tmp_path):
    cfg = _write_toml(
        tmp_path,
        """
[[worker]]
name = "bare"
suite = "^a\\\\."
instance_type = "m6i.xlarge"

[[worker]]
name = "ec2_od"
suite = "^b\\\\."
ec2 = { instance_type = "m6i.2xlarge", market_type = "on-demand" }
real = false

[[worker]]
name = "managed"
suite = "^c\\\\."
runs_on = "ubuntu-22.04"
""",
    )
    workers = paw.load_workers(cfg)
    assert [(w.name, w.instance_type, w.runs_on, w.market_type, w.real) for w in workers] == [
        ("bare", "m6i.xlarge", "", "spot", True),
        ("ec2_od", "m6i.2xlarge", "", "on-demand", False),
        ("managed", "ubuntu-22.04", "ubuntu-22.04", "", True),
    ]


def test_load_workers_default_instance_type_and_ec2_spot(tmp_path):
    cfg = _write_toml(
        tmp_path,
        """
[[worker]]
name = "defaults"
suite = "^a\\\\."

[[worker]]
name = "explicit_spot"
suite = "^b\\\\."
ec2 = { instance_type = "r6i.xlarge" }
""",
    )
    workers = paw.load_workers(cfg)
    assert workers[0].instance_type == "m6i.4xlarge"
    assert workers[0].market_type == "spot"
    assert workers[1].instance_type == "r6i.xlarge"
    assert workers[1].market_type == "spot"


@pytest.mark.parametrize(
    "toml_body,match",
    [
        ("", "no workers"),
        ('[[worker]]\nsuite = "^a\\\\."\n', "no name"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\n[[worker]]\nname = "a"\nsuite = "^b\\\\."\n', "more than once"),
        (
            '[[worker]]\nname = "a"\nsuite = "^a\\\\."\ninstance_type = "m6i.xlarge"\nec2 = { instance_type = "m6i.2xlarge" }\n',
            "both",
        ),
        (
            '[[worker]]\nname = "a"\nsuite = "^a\\\\."\nruns_on = "ubuntu-22.04"\nec2 = { instance_type = "m6i.xlarge" }\n',
            "runs_on",
        ),
        (
            '[[worker]]\nname = "a"\nsuite = "^a\\\\."\nruns_on = "ubuntu-22.04"\ninstance_type = "m6i.xlarge"\n',
            "runs_on",
        ),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nec2 = { instance_type = "m6i.xlarge", bogus = 1 }\n', "bogus"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nec2 = { market_type = "reserved" }\n', "market_type"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nreal = "yes"\n', "real"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nruns_on = ""\n', "non-empty string"),
        ('bogus_top = 1\n[[worker]]\nname = "a"\nsuite = "^a\\\\."\n', "unknown top-level keys"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nbogus_key = 1\n', "unknown keys"),
        ('[[worker]]\nname = "a,b"\nsuite = "^a\\\\."\n', "must match"),
        ('[[worker]]\nname = "a\\nb"\nsuite = "^a\\\\."\n', "newline"),
        ('[[worker]]\nname = "a\\n"\nsuite = "^a\\\\."\n', "newline"),
        ('[[worker]]\nname = "a\\rb"\nsuite = "^a\\\\."\n', "newline"),
        ('[[worker]]\nname = "a b"\nsuite = "^a\\\\."\n', "must match"),
        ('[[worker]]\nname = "a"\nsuite = "[unclosed"\n', "not a valid regex"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\nec2 = "spot"\n', "not a table"),
        ('[[worker]]\nname = "a"\nsuite = "^a\\\\."\ninstance_type = "not_an_instance"\n', "invalid EC2 instance_type"),
    ],
)
def test_load_workers_rejects_invalid_configs(tmp_path, toml_body, match):
    cfg = _write_toml(tmp_path, toml_body)
    with pytest.raises(paw.PlanError, match=match):
        paw.load_workers(cfg)


def test_load_workers_rejects_missing_and_malformed_toml(tmp_path):
    with pytest.raises(paw.PlanError, match="cannot load"):
        paw.load_workers(tmp_path / "missing.toml")
    malformed = _write_toml(tmp_path, "[[worker]\nname = 'oops'\n")
    with pytest.raises(paw.PlanError, match="cannot load"):
        paw.load_workers(malformed)


@pytest.mark.parametrize(
    "label",
    [
        "windows",
        "macos",
        "windows-latest",
        "windows-2022",
        "macos-14",
        "ubuntu-24.04-arm",
        "linux-arm64",
        "linux-aarch64",
    ],
)
def test_rejects_non_linux_or_foreign_arch_runs_on(tmp_path, label):
    cfg = _write_toml(
        tmp_path,
        f'[[worker]]\nname = "bad"\nsuite = "^a\\\\."\nruns_on = "{label}"\n',
    )
    with pytest.raises(paw.PlanError):
        paw.load_workers(cfg)

    with pytest.raises(paw.PlanError):
        paw.WorkerSpec(name="bad", suite="^a\\.", runs_on=label)


@pytest.mark.parametrize(
    "instance_type",
    [
        "m6g.xlarge",
        "m7g.xlarge",
        "c6g.xlarge",
        "c7g.xlarge",
        "r6g.xlarge",
        "r7g.xlarge",
        "t4g.xlarge",
        "a1.xlarge",
        "g5g.xlarge",
    ],
)
def test_rejects_arm_graviton_instance_types(tmp_path, instance_type):
    cfg = _write_toml(
        tmp_path,
        f'[[worker]]\nname = "arm_ec2"\nsuite = "^a\\\\."\ninstance_type = "{instance_type}"\n',
    )
    with pytest.raises(paw.PlanError, match="ARM/Graviton"):
        paw.load_workers(cfg)

    with pytest.raises(paw.PlanError, match="ARM/Graviton"):
        paw.WorkerSpec(name="arm_ec2", suite="^a\\.", instance_type=instance_type)


def test_workerspec_normalizes_managed_fields_and_validates_suite():
    spec = paw.WorkerSpec(name="managed", suite="^a\\.", runs_on=" ubuntu-22.04 ")
    assert spec.managed is True
    assert spec.runs_on == "ubuntu-22.04"
    assert spec.instance_type == "ubuntu-22.04"
    assert spec.market_type == ""

    with pytest.raises(paw.PlanError, match="not a valid regex"):
        paw.WorkerSpec(name="bad_suite", suite="(unclosed")


def test_resolve_commits_head_explicit_and_all_tags(tmp_path):
    repo, shas = _init_repo_with_tags(tmp_path)
    assert paw.resolve_commits(repo) == [shas["v6.1.0"]]
    assert paw.resolve_commits(repo, commit=shas["v5.3.0"]) == [shas["v5.3.0"]]
    assert paw.resolve_commits(repo, commit=shas["v5.3.0"].upper()) == [shas["v5.3.0"]]
    assert paw.resolve_commits(repo, commit="HEAD~1") == [shas["5.4.0"]]
    assert paw.resolve_commits(repo, all_tags=True) == [shas["v5.3.0"], shas["v6.1.0"]]

    with pytest.raises(paw.PlanError, match="both"):
        paw.resolve_commits(repo, commit=SHA_A, all_tags=True)
    with pytest.raises(paw.PlanError):
        paw.resolve_commits(repo, commit="does-not-exist")
    with pytest.raises(paw.PlanError):
        paw.resolve_commits(repo, commit="f" * 40)


def test_resolve_commits_sorts_tags_by_semver(tmp_path):
    repo, shas = _init_repo_with_tags(tmp_path, tags=("v5.10.0", "v5.3.0", "v6.1.0", "v5.9.2"))
    assert paw.resolve_commits(repo, all_tags=True) == [
        shas["v5.3.0"],
        shas["v5.9.2"],
        shas["v5.10.0"],
        shas["v6.1.0"],
    ]


def test_plan_matrix_storage_filtering_and_commit_major_order():
    workers = [
        paw.WorkerSpec(name="w_real", suite="^a\\.", instance_type="m6i.2xlarge", real=True, market_type="spot"),
        paw.WorkerSpec(name="w_lmdb", suite="^b\\.", instance_type="m6i.xlarge", real=False, market_type="on-demand"),
        paw.WorkerSpec(name="w_managed", suite="^c\\.", runs_on="ubuntu-22.04", real=True),
    ]
    full = paw.plan_matrix(workers, commits=[SHA_A, SHA_B], storage="ALL")
    assert [(e["commit"], e["worker"], e["market_type"], e["runs_on"], e["instance_type"]) for e in full] == [
        (SHA_A, "w_real", "spot", "", "m6i.2xlarge"),
        (SHA_A, "w_lmdb", "", "", "m6i.xlarge"),
        (SHA_A, "w_managed", "", "ubuntu-22.04", "ubuntu-22.04"),
        (SHA_B, "w_real", "spot", "", "m6i.2xlarge"),
        (SHA_B, "w_lmdb", "", "", "m6i.xlarge"),
        (SHA_B, "w_managed", "", "ubuntu-22.04", "ubuntu-22.04"),
    ]
    real_only = paw.plan_matrix(workers, commits=[SHA_A], storage="REAL")
    assert [e["worker"] for e in real_only] == ["w_real", "w_managed"]
    lmdb = paw.plan_matrix(workers, commits=[SHA_A], storage="LMDB")
    assert len(lmdb) == 3

    with pytest.raises(paw.PlanError, match="storage"):
        paw.plan_matrix(workers, commits=[SHA_A], storage="S3")
    with pytest.raises(paw.PlanError, match="REAL"):
        paw.plan_matrix([workers[1]], commits=[SHA_A], storage="REAL")


def test_plan_matrix_suite_overwrite_borrows_first_surviving_worker():
    workers = [
        paw.WorkerSpec(name="lmdb_first", suite="^a\\.", instance_type="m6i.xlarge", real=False),
        paw.WorkerSpec(name="real_second", suite="^b\\.", instance_type="m6i.2xlarge", real=True),
    ]
    matrix = paw.plan_matrix(workers, commits=[SHA_A, SHA_B], storage="REAL", suite_overwrite="^list_symbols\\.")
    expected_suite = r"^(?!(?s:.*)<Storage\.(?!AMAZON:)\w+: \d+>).*(?:^list_symbols\.)"
    assert matrix == [
        {
            "worker": "real_second",
            "suite": expected_suite,
            "commit": SHA_A,
            "instance_type": "m6i.2xlarge",
            "runs_on": "",
            "market_type": "spot",
        },
        {
            "worker": "real_second",
            "suite": expected_suite,
            "commit": SHA_B,
            "instance_type": "m6i.2xlarge",
            "runs_on": "",
            "market_type": "spot",
        },
    ]
    lmdb_overwrite = paw.plan_matrix(workers, commits=[SHA_A], storage="LMDB", suite_overwrite="^list_symbols\\.")
    assert lmdb_overwrite[0]["suite"] == r"^(?!(?s:.*)<Storage\.(?!LMDB:)\w+: \d+>).*(?:^list_symbols\.)"
    all_overwrite = paw.plan_matrix(workers, commits=[SHA_A], storage="ALL", suite_overwrite="^list_symbols\\.")
    assert all_overwrite[0]["suite"] == "^list_symbols\\."


def test_plan_matrix_enforces_256_job_cap():
    workers = [paw.WorkerSpec(name=f"w{i}", suite=f"^s{i}\\.") for i in range(129)]
    with pytest.raises(paw.PlanError, match="256"):
        paw.plan_matrix(workers, commits=[SHA_A, SHA_B])
    assert len(paw.plan_matrix(workers[:128], commits=[SHA_A, SHA_B])) == 256


def test_plan_matrix_empty_workers_and_invalid_suite_overwrite():
    with pytest.raises(paw.PlanError, match="no workers"):
        paw.plan_matrix([], commits=[SHA_A])
    worker = paw.WorkerSpec(name="w", suite="^a\\.")
    with pytest.raises(paw.PlanError, match="suite_overwrite"):
        paw.plan_matrix([worker], commits=[SHA_A], suite_overwrite="[unclosed")


def test_format_summary_escapes_gfm_metacharacters():
    matrix = [
        {
            "worker": "alpha",
            "instance_type": "m6i.xlarge",
            "market_type": "spot",
            "runs_on": "",
            "commit": SHA_A,
            "suite": "^arrow\\.(time|peakmem)_`x`\r\ny",
        }
    ]
    summary = paw._format_summary(matrix)
    lines = summary.splitlines()
    assert len(lines) == 3
    row = lines[2]
    assert "\\|" in row
    assert "\\`" in row
    assert row.count(" | ") == 4
    assert "`^arrow\\.(time\\|peakmem)_\\`x\\`  y`" in row


def test_cli_writes_github_output_and_summary(tmp_path, monkeypatch):
    repo, shas = _init_repo_with_tags(tmp_path)
    cfg = _write_toml(
        tmp_path,
        """
[[worker]]
name = "alpha"
suite = "^alpha\\\\."
instance_type = "m6i.2xlarge"

[[worker]]
name = "beta"
suite = "^beta\\\\."
instance_type = "m6i.xlarge"
real = false
""",
    )
    out_file = tmp_path / "github_output.txt"
    sum_file = tmp_path / "github_summary.md"
    monkeypatch.setenv("GITHUB_OUTPUT", str(out_file))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(sum_file))

    rc = paw.main(["--config", str(cfg), "--repo", str(repo), "--storage", "LMDB"])
    assert rc == 0

    outputs = dict(line.split("=", 1) for line in out_file.read_text().splitlines())
    matrix = json.loads(outputs["matrix"])
    assert [e["worker"] for e in matrix] == ["alpha", "beta"]
    assert outputs["commit"] == shas["v6.1.0"]
    assert outputs["workers"] == "alpha,beta"

    summary = sum_file.read_text()
    assert "| Worker |" in summary
    assert "`alpha`" in summary
    assert r"`^(?!(?s:.*)<Storage\.(?!LMDB:)\w+: \d+>).*(?:^alpha\.)`" in summary


def test_cli_stdout_fallback_and_error_exit_codes(tmp_path, monkeypatch, capsys):
    repo, shas = _init_repo_with_tags(tmp_path, tags=("v5.2.0",))
    cfg = _write_toml(tmp_path, '[[worker]]\nname = "alpha"\nsuite = "^alpha\\\\."\n')
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)

    rc = paw.main(["--config", str(cfg), "--repo", str(repo)])
    assert rc == 0
    out = capsys.readouterr().out
    assert f"commit={shas['v5.2.0']}" in out
    assert "workers=alpha" in out
    assert "| Worker |" in out

    assert paw.main(["--config", str(cfg), "--repo", str(repo), "--all-tags"]) == 1
    assert "no commits resolved" in capsys.readouterr().err

    assert paw.main(["--config", str(tmp_path / "missing.toml"), "--repo", str(repo)]) == 1
    assert "error:" in capsys.readouterr().err


def test_real_workers_toml_loads_15_on_lmdb_and_10_on_real():
    workers = paw.load_workers(WORKERS_TOML)
    assert len(workers) == 15
    assert len(paw.plan_matrix(workers, commits=[SHA_A], storage="LMDB")) == 15
    assert len(paw.plan_matrix(workers, commits=[SHA_A], storage="ALL")) == 15
    real = paw.plan_matrix(workers, commits=[SHA_A], storage="REAL")
    assert len(real) == 10
    assert all(entry["market_type"] == "spot" and entry["runs_on"] == "" for entry in real)
    assert len({w.name for w in workers}) == 15
    assert not workers[0].name.startswith("merge_")
    assert "merge_functions" not in workers[0].suite
    assert workers[0].real is True
    for w in workers:
        has_merge = "merge_functions" in w.suite
        assert w.name.startswith("merge_") == has_merge, f"{w.name} merge_ prefix mismatch"
        if has_merge:
            assert w.real is False, f"{w.name} mixes merge_functions into a real=true worker"


def test_real_workers_toml_real_flags_match_amazon_combos():
    workers = paw.load_workers(WORKERS_TOML)
    entries = _expand_benchmark_entries(json.loads(BENCHMARKS_JSON.read_text()))
    amazon_entries = [e for e in entries if "<Storage.AMAZON: 1>" in e]
    for w in workers:
        pat = re.compile(w.suite)
        has_amazon = any(pat.search(entry) for entry in amazon_entries)
        assert w.real == has_amazon, f"{w.name}: real={w.real} but has_amazon={has_amazon}"


def _expand_benchmark_entries(raw: dict) -> list[str]:
    entries = []
    for name, meta in sorted(raw.items()):
        if not isinstance(meta, dict):
            continue
        params = meta.get("params") or []
        if params:
            entries.extend(f"{name}({', '.join(combo)})" for combo in itertools.product(*params))
        else:
            entries.append(name)
    return entries


def _partition_entries(entries: list[str], items: list[dict]) -> tuple[dict[str, int], list[str], list[tuple]]:
    compiled = [(item["worker"], re.compile(item["suite"])) for item in items]
    hits_by_worker = {item["worker"]: 0 for item in items}
    unmatched = []
    overlaps = []
    for entry in entries:
        hits = [name for name, pat in compiled if pat.search(entry)]
        if not hits:
            unmatched.append(entry)
        elif len(hits) > 1:
            overlaps.append((entry, hits))
        else:
            hits_by_worker[hits[0]] += 1
    return hits_by_worker, unmatched, overlaps


def test_real_workers_toml_partitions_benchmarks_json_exactly_once():
    workers = paw.load_workers(WORKERS_TOML)
    entries = _expand_benchmark_entries(json.loads(BENCHMARKS_JSON.read_text()))
    assert entries

    worker_hits, unmatched, overlaps = _partition_entries(
        entries, [{"worker": w.name, "suite": w.suite} for w in workers]
    )
    assert unmatched == []
    assert overlaps == []
    assert {name: count for name, count in worker_hits.items() if count == 0} == {}


def test_apply_storage_exclusion_handles_anchored_unanchored_and_existing():
    lmdb_anchored = re.compile(paw._apply_storage_exclusion("^a\\.|^b\\.", "LMDB", "suite"))
    assert lmdb_anchored.search("a.Bench.time_x(<Storage.LMDB: 2>)")
    assert lmdb_anchored.search("b.Bench.time_y()")
    assert not lmdb_anchored.search("a.Bench.time_x(<Storage.AMAZON: 1>)")
    assert not lmdb_anchored.search("a.Bench.time_x(<Storage.GOOGLE: 3>)")
    assert not lmdb_anchored.search("a.Bench.time_x(<Storage.AZURE: 4>)")
    assert not lmdb_anchored.search("b.Bench.time_y(<Storage.AMAZON: 1>)")
    assert not lmdb_anchored.search("prefix.a.Bench.time_x(<Storage.LMDB: 2>)")
    assert not lmdb_anchored.search("a.Bench.time_x('line\n', <Storage.AMAZON: 1>)")

    lmdb_unanchored = re.compile(paw._apply_storage_exclusion("time_read", "LMDB", "suite"))
    assert lmdb_unanchored.search("pkg.Bench.time_read(<Storage.LMDB: 2>)")
    assert not lmdb_unanchored.search("pkg.Bench.time_read(<Storage.AMAZON: 1>)")
    assert not lmdb_unanchored.search("pkg(<Storage.AMAZON: 1>).time_read")

    lmdb_mixed = re.compile(paw._apply_storage_exclusion("^foo|bar", "LMDB", "suite"))
    assert lmdb_mixed.search("foo(<Storage.LMDB: 2>)")
    assert lmdb_mixed.search("bar(<Storage.LMDB: 2>)")
    assert lmdb_mixed.search("x.bar(<Storage.LMDB: 2>)")
    assert not lmdb_mixed.search("x.foo(<Storage.LMDB: 2>)")
    assert not lmdb_mixed.search("x.bar(<Storage.AMAZON: 1>)")

    real_pat = re.compile(paw._apply_storage_exclusion("^a\\.", "REAL", "suite"))
    assert real_pat.search("a.Bench.time_x(<Storage.AMAZON: 1>)")
    assert real_pat.search("a.Bench.time_y()")
    assert not real_pat.search("a.Bench.time_x(<Storage.LMDB: 2>)")
    assert not real_pat.search("a.Bench.time_x(<Storage.GOOGLE: 3>)")

    for passthrough in ("ALL", "", None):
        assert paw._apply_storage_exclusion("^a\\.", passthrough, "suite") == "^a\\."

    # Positive mention of an excluded storage must STILL be wrapped so it stays excluded.
    positive_amz = paw._apply_storage_exclusion(r"^a\.<Storage\.AMAZON: 1>", "LMDB", "suite")
    assert not re.search(positive_amz, "a.<Storage.AMAZON: 1>")
    # Exact prefix wrapping is idempotent.
    assert paw._apply_storage_exclusion(positive_amz, "LMDB", "suite") == positive_amz

    with pytest.raises(paw.PlanError, match="not a valid regex"):
        paw._apply_storage_exclusion("(?i)^foo", "LMDB", "bad")


def test_planned_lmdb_matrix_excludes_amazon_and_covers_all_non_amazon():
    workers = paw.load_workers(WORKERS_TOML)
    entries = _expand_benchmark_entries(json.loads(BENCHMARKS_JSON.read_text()))
    lmdb_matrix = paw.plan_matrix(workers, commits=[SHA_A], storage="LMDB")

    amazon_entries = [e for e in entries if "<Storage.AMAZON: 1>" in e]
    non_amazon_entries = [e for e in entries if "<Storage.AMAZON: 1>" not in e]
    assert all(not re.search(row["suite"], entry) for row in lmdb_matrix for entry in amazon_entries)

    hits, unmatched, overlaps = _partition_entries(non_amazon_entries, lmdb_matrix)
    assert unmatched == []
    assert overlaps == []
    assert sum(hits.values()) == len(non_amazon_entries)
    assert {name: count for name, count in hits.items() if count == 0} == {}


def test_planned_real_matrix_excludes_lmdb_and_preserves_all_mode():
    workers = paw.load_workers(WORKERS_TOML)
    entries = _expand_benchmark_entries(json.loads(BENCHMARKS_JSON.read_text()))
    real_workers = [w for w in workers if w.real]
    raw_real_compiled = [re.compile(w.suite) for w in real_workers]
    real_matrix = paw.plan_matrix(workers, commits=[SHA_A], storage="REAL")

    lmdb_entries = [e for e in entries if "<Storage.LMDB: 2>" in e]
    expected_real_entries = [
        e for e in entries if "<Storage.LMDB: 2>" not in e and any(p.search(e) for p in raw_real_compiled)
    ]
    assert all(not re.search(row["suite"], entry) for row in real_matrix for entry in lmdb_entries)

    hits, unmatched, overlaps = _partition_entries(expected_real_entries, real_matrix)
    assert unmatched == []
    assert overlaps == []
    assert {name: count for name, count in hits.items() if count == 0} == {}

    all_matrix = paw.plan_matrix(workers, commits=[SHA_A], storage="ALL")
    assert [e["suite"] for e in all_matrix] == [w.suite for w in workers]


def test_ec2_runner_jobs_workflow_declares_and_forwards_market_type():
    data = yaml.safe_load(EC2_WORKFLOW.read_text())
    # PyYAML parses the top-level `on:` key as boolean True under YAML 1.1
    on_block = data.get("on", data.get(True))
    inputs = on_block["workflow_call"]["inputs"]
    assert "market-type" in inputs
    assert inputs["market-type"]["default"] == ""
    assert inputs["market-type"]["type"] == "string"

    steps = data["jobs"]["start-runner"]["steps"]
    start_idx = next(i for i, step in enumerate(steps) if step.get("name") == "Start EC2 runner")
    start_step = steps[start_idx]
    assert start_step["with"]["market-type"] == "${{ inputs.market-type }}"

    assert start_idx > 0
    validate_step = steps[start_idx - 1]
    assert validate_step["env"]["MARKET_TYPE"] == "${{ inputs.market-type }}"
    script = validate_step["run"]
    assert "::error::" in script
    assert "exit 1" in script

    for value in ("", "spot"):
        res = subprocess.run(["sh", "-c", script], env={**os.environ, "MARKET_TYPE": value}, capture_output=True)
        assert res.returncode == 0
    for value in ("on-demand", "reserved", " spot "):
        res = subprocess.run(
            ["sh", "-c", script], env={**os.environ, "MARKET_TYPE": value}, capture_output=True, text=True
        )
        assert res.returncode == 1
        assert "::error::" in res.stdout
