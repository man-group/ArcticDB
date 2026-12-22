"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import re
import stat
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = REPO_ROOT / ".github" / "workflows"


def _load_yaml(path: Path) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict), f"{path} did not parse as a mapping"
    return data


def _workflow_call_inputs(workflow: dict) -> dict:
    triggers = workflow.get("on") if "on" in workflow else workflow.get(True)
    assert isinstance(triggers, dict), "missing workflow triggers"
    wc = triggers.get("workflow_call")
    assert isinstance(wc, dict), "missing workflow_call trigger"
    return wc.get("inputs") or {}


def _as_list(needs) -> list[str]:
    if isinstance(needs, str):
        return [needs]
    return list(needs or [])


def _required_inputs(inputs: dict) -> set[str]:
    required = set()
    for name, spec in inputs.items():
        if isinstance(spec, dict) and spec.get("required"):
            required.add(name)
    return required


def _ec2_caller_jobs(worker: dict) -> list[dict]:
    callers = []
    for job in worker["jobs"].values():
        if isinstance(job, dict) and job.get("uses") == "./.github/workflows/ec2_runner_jobs.yml":
            callers.append(job)
    return callers


def _job_steps(job) -> list[dict]:
    if not isinstance(job, dict):
        return []
    return [step for step in job.get("steps") or [] if isinstance(step, dict)]


def _upload_artifact_steps(jobs: dict) -> list[dict]:
    uploads = []
    for job in jobs.values():
        for step in _job_steps(job):
            if str(step.get("uses", "")).startswith("actions/upload-artifact@"):
                uploads.append(step)
    return uploads


def _step_by_name(job: dict, name: str) -> dict:
    return next(s for s in _job_steps(job) if s.get("name") == name)


def _step_by_id(job: dict, step_id: str) -> dict:
    return next(s for s in _job_steps(job) if s.get("id") == step_id)


def _write_executable(path: Path, body: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def _parse_github_output(path: Path) -> dict[str, str]:
    outputs = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            outputs[key] = value
    return outputs


def test_workflows_parse_cleanly():
    for name in ("analysis_workflow.yml", "benchmark_worker.yml", "ec2_runner_jobs.yml"):
        _load_yaml(WORKFLOWS / name)


def test_legacy_files_removed():
    assert not (WORKFLOWS / "benchmark_commits.yml").exists()
    assert not (REPO_ROOT / "build_tooling" / "get_commits_for_benchmark.py").exists()


def test_analysis_workflow_concurrency_non_cancelling():
    wf = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    concurrency = wf.get("concurrency")
    assert isinstance(concurrency, dict)
    assert concurrency.get("cancel-in-progress") is False
    group = str(concurrency.get("group", ""))
    assert "github.workflow" in group
    assert "github.ref" in group
    assert "github.event_name" not in group


def test_benchmark_workers_fail_fast_false():
    wf = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    workers_job = wf["jobs"]["benchmark_workers"]
    assert workers_job["strategy"]["fail-fast"] is False


def test_analysis_workflow_needs_graph():
    jobs = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]
    assert _as_list(jobs["plan_benchmarks"]["needs"]) == ["detect_changes"]
    assert _as_list(jobs["cibw_docker_image"]["needs"]) == ["detect_changes"]
    assert _as_list(jobs["build_benchmark_wheel"]["needs"]) == ["cibw_docker_image"]
    assert _as_list(jobs["test_asv_tooling"]["needs"]) == ["build_benchmark_wheel"]
    assert "test_asv_results_collect.py" in yaml.safe_dump(jobs["test_asv_tooling"])
    assert set(_as_list(jobs["benchmark_workers"]["needs"])) == {"plan_benchmarks", "build_benchmark_wheel"}
    assert set(_as_list(jobs["collect_benchmark_results"]["needs"])) == {"plan_benchmarks", "benchmark_workers"}
    assert set(_as_list(jobs["publish_benchmark_results_to_gh_pages"]["needs"])) == {
        "benchmark_workers",
        "collect_benchmark_results",
    }
    publish_if = str(jobs["publish_benchmark_results_to_gh_pages"].get("if", ""))
    assert "github.event_name == 'schedule'" in publish_if
    assert "needs.benchmark_workers.result == 'success'" in publish_if
    assert "get_commits_to_benchmark" not in jobs
    assert "benchmark_commits" not in jobs


def test_benchmark_workers_input_contract():
    analysis = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")

    worker_inputs = _workflow_call_inputs(worker)
    passed_to_worker = analysis["jobs"]["benchmark_workers"]["with"]
    assert set(passed_to_worker) <= set(worker_inputs)
    assert _required_inputs(worker_inputs) <= set(passed_to_worker)


def test_ec2_runner_input_contracts():
    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")
    ec2 = _load_yaml(WORKFLOWS / "ec2_runner_jobs.yml")

    ec2_inputs = _workflow_call_inputs(ec2)
    required_ec2 = _required_inputs(ec2_inputs)
    ec2_callers = _ec2_caller_jobs(worker)
    assert ec2_callers, "benchmark_worker.yml must call ec2_runner_jobs.yml"
    for job in ec2_callers:
        passed = job.get("with") or {}
        assert set(passed) <= set(ec2_inputs)
        assert required_ec2 <= set(passed)


def test_ec2_runner_stop_does_not_ignore_errors():
    ec2_jobs = _load_yaml(WORKFLOWS / "ec2_runner_jobs.yml")["jobs"]
    assert ec2_jobs["stop-runner"].get("continue-on-error") is not True
    start_step = _step_by_id(ec2_jobs["start-runner"], "start-ec2-runner")
    assert start_step.get("continue-on-error") is True


def test_build_yml_runs_parallel_workflow_tests():
    build_jobs = _load_yaml(WORKFLOWS / "build.yml")["jobs"]
    run_step = _step_by_name(build_jobs["test_build_tooling"], "Run build_tooling tests")
    assert "build_tooling/test_plan_asv_workers.py" in run_step["run"]
    assert "build_tooling/test_parallel_workflows.py" in run_step["run"]


def test_benchmark_worker_lifecycle_jobs():
    jobs = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]
    assert "stop" in jobs
    stop_if = str(jobs["stop"].get("if", ""))
    assert "always()" in stop_if
    assert "inputs.runs_on == ''" in stop_if
    assert "needs.start.outputs.ec2-instance-id != ''" in stop_if
    assert "needs.start.outputs.label != ''" in stop_if
    assert "no_runner" in jobs
    assert "label" in str(jobs["no_runner"].get("if", ""))


def test_benchmark_worker_s3_creds_and_token_scoping():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    env = bench["env"]
    assert "inputs.storage != 'LMDB'" in str(env["ARCTICDB_REAL_S3_ACCESS_KEY"])
    assert "inputs.storage != 'LMDB'" in str(env["ARCTICDB_REAL_S3_SECRET_KEY"])

    checkout = _step_by_name(bench, "Check out commit under benchmark")
    assert checkout["with"]["token"] == "${{ secrets.ARCTICDB_TEST_PAT || github.token }}"  # noqa: S105


def test_benchmark_worker_runtime_contracts():
    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")
    bench = worker["jobs"]["bench"]
    assert "!cancelled()" in str(bench.get("if", ""))
    assert "always()" not in str(bench.get("if", ""))
    assert "ACTIONS_ALLOW_USE_UNSECURE_NODE_VERSION" not in (bench.get("env") or {})

    text = (WORKFLOWS / "benchmark_worker.yml").read_text(encoding="utf-8")
    assert "169.254.169.254" in text or "instance-life-cycle" in text
    assert 'ARCTICDB_PERSISTENT_STORAGE_SHARED_PATH_PREFIX="${WORKER}-${COMMIT:0:8}-a${GITHUB_RUN_ATTEMPT}"' in text
    assert "aws s3api head-bucket" in text
    assert 's3_args=(--endpoint-url "https://${ARCTICDB_REAL_S3_ENDPOINT}" --region "${ARCTICDB_REAL_S3_REGION}")' in text
    assert 'aws s3 mb "${s3_args[@]}" "s3://${ARCTICDB_REAL_S3_BUCKET}"' in text
    assert "put-bucket-lifecycle-configuration" in text
    assert 'asv run --python=same --show-stderr --durations all --bench="$SUITE"' in text


def test_benchmark_worker_checkout_and_artifact_contracts():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    checkout = _step_by_name(bench, "Check out commit under benchmark")
    assert checkout["with"]["persist-credentials"] is False

    download = _step_by_name(bench, "Download benchmark wheel")
    assert download["uses"] == "actions/download-artifact@v4"

    artifact_step = _step_by_id(bench, "artifact")
    assert "asv-worker-${WORKER}-${COMMIT:0:8}" in artifact_step["run"]

    upload = _step_by_name(bench, "Upload worker result")
    assert "steps.artifact.outputs.name != ''" in str(upload.get("if", ""))
    assert upload["with"]["overwrite"] is True


def test_benchmark_worker_venv_and_machine_setup():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    provision_run = _step_by_name(bench, "Provision clean benchmark venv")["run"]
    assert "python3.11 -m venv ./bench_venv" in provision_run
    assert provision_run.count("asv machine") == 1
    assert '--machine "$WORKER"' in provision_run
    assert 'if [ "${#wheels[@]}" -ne 1 ]' in provision_run
    assert "head -1" not in provision_run


def test_asv_git_dependency_pinned_to_sha():
    pin_re = re.compile(r"asv @ git\+https://github\.com/airspeed-velocity/asv@([0-9a-f]{40})\b")
    for name in ("benchmark_worker.yml", "analysis_workflow.yml"):
        text = (WORKFLOWS / name).read_text(encoding="utf-8")
        assert "airspeed-velocity/asv" in text
        matches = re.findall(r"git\+https://github\.com/airspeed-velocity/asv[^\s\"']*", text)
        assert matches, f"expected pinned asv git dependency in {name}"
        assert all(pin_re.search(f"asv @ {m}") for m in matches), f"unpinned asv in {name}: {matches}"


def test_benchmark_worker_upload_steps_overwrite():
    jobs = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]
    upload_steps = _upload_artifact_steps(jobs)
    assert upload_steps, "expected an upload-artifact step in benchmark_worker.yml"
    assert all((step.get("with") or {}).get("overwrite") is True for step in upload_steps)


def test_analysis_workflow_inputs():
    text = (WORKFLOWS / "analysis_workflow.yml").read_text(encoding="utf-8")
    assert "benchmark_all_tags" not in text
    assert "inputs.run_all_benchmarks" in text


def test_analysis_workflow_lean_wheel():
    wheel_job = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["build_benchmark_wheel"]
    wheel_env = wheel_job["env"]
    assert wheel_env["CIBW_BUILD"] == "cp311-manylinux_x86_64"
    assert wheel_env["ARCTIC_CMAKE_PRESET"] == "linux-release"
    assert "CIBW_ENVIRONMENT_LINUX" not in wheel_env
    assert "ACTIONS_ALLOW_USE_UNSECURE_NODE_VERSION" not in wheel_env

    sccache_step = _step_by_name(wheel_job, "Configure sccache")
    assert sccache_step["uses"] == "./.github/actions/setup_sccache"
    build_run = _step_by_name(wheel_job, "Build wheel")["run"]
    assert "pipx" not in build_run
    assert "python -m cibuildwheel" in build_run

    wheel_yaml = yaml.safe_dump(wheel_job)
    for forbidden in ("DWARF", "objcopy", "linux-release-symbols", "KEEP_DEBUG_SYMBOLS"):
        assert forbidden not in wheel_yaml

    upload = _step_by_name(wheel_job, "Upload wheel artifact")
    assert upload["uses"] == "actions/upload-artifact@v4"
    assert upload["with"]["overwrite"] is True


def test_analysis_workflow_permissions_and_fanout():
    jobs = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]
    assert jobs["cibw_docker_image"]["permissions"]["contents"] == "read"
    assert jobs["benchmark_workers"]["permissions"]["actions"] == "read"
    assert jobs["benchmark_workers"]["secrets"] == "inherit"
    assert jobs["benchmark_workers"]["strategy"]["max-parallel"] == 16
    assert jobs["collect_benchmark_results"]["permissions"]["actions"] == "read"


def test_plan_outputs_cover_all_references():
    text = (WORKFLOWS / "analysis_workflow.yml").read_text(encoding="utf-8")
    declared = set(_load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["plan_benchmarks"]["outputs"])
    referenced = set(re.findall(r"needs\.plan_benchmarks\.outputs\.([A-Za-z0-9_-]+)", text))
    assert referenced
    assert referenced <= declared


def test_plan_storage_and_bucket_guards():
    plan_steps = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["plan_benchmarks"]["steps"]
    bucket_step = plan_steps[-1]
    assert bucket_step["id"] == "bucket"
    assert "steps.storage.outputs.storage != 'LMDB'" in bucket_step["if"]
    assert "https://${ARCTICDB_REAL_S3_ENDPOINT}" in bucket_step["run"]
    assert "http://${ARCTICDB_REAL_S3_ENDPOINT}" not in bucket_step["run"]
    assert "put-bucket-lifecycle-configuration" in bucket_step["run"]
    assert '"Expiration":{"Days":2}' in bucket_step["run"]
    assert '"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}' in bucket_step["run"]

    resolve_step = next(s for s in plan_steps if s.get("id") == "storage")
    assert "github.ref_name" not in yaml.safe_dump(resolve_step)
    assert "schedule" in resolve_step["run"]

    plan_run = next(s for s in plan_steps if s.get("id") == "plan")["run"]
    assert "--all-tags" not in plan_run
    assert "run_all_benchmarks is not yet supported" in plan_run
    assert '--suite-overwrite="$SUITE_OVERWRITE"' in plan_run


def test_collect_artifact_and_cancel_guards():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    steps = _job_steps(collect)
    prep_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Prepare artifacts directory")
    download_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Download worker artifacts")
    assert prep_idx < download_idx
    assert "mkdir -p all-artifacts" in steps[prep_idx]["run"]
    download = steps[download_idx]
    assert download["id"] == "download_artifacts"
    assert download["uses"] == "actions/download-artifact@v4"
    assert download["with"]["pattern"] == "asv-worker-*"

    collection_steps = [s for s in steps if s.get("name") != "Delete test bucket"]
    assert collection_steps
    assert all("!cancelled()" in str(s.get("if", "")) for s in collection_steps)
    assert all("needs.benchmark_workers.result != 'cancelled'" in str(s.get("if", "")) for s in collection_steps)


@pytest.mark.parametrize(
    ("ref", "ref_name", "event", "storage", "suite_overwrite", "expected"),
    [
        ("refs/heads/master", "master", "schedule", "ALL", "", "asv_results"),
        ("refs/heads/master", "master", "schedule", "ALL", "   ", "asv_results"),
        ("refs/heads/master", "master", "push", "LMDB", "", "asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "ALL", "", "asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "REAL", "", "master_override_asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "LMDB", "", "master_override_asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "ALL", "bench_foo", "master_override_asv_results"),
        ("refs/heads/master", "master", "schedule", "ALL", "  bench_foo  ", "master_override_asv_results"),
        ("refs/heads/feat/foo", "feat/foo", "pull_request", "LMDB", "", "feat_foo_asv_results"),
    ],
)
def test_derive_library_name_routing(tmp_path, ref, ref_name, event, storage, suite_overwrite, expected):
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    lib_step = _step_by_id(collect, "library")
    assert "STORAGE" in lib_step["env"]
    assert "SUITE_OVERWRITE" in lib_step["env"]

    gh_output = tmp_path / "github_output"
    gh_output.write_text("", encoding="utf-8")
    subprocess.run(
        ["bash", "-e", "-c", lib_step["run"]],
        check=True,
        env={
            "GITHUB_REF": ref,
            "GITHUB_REF_NAME": ref_name,
            "GITHUB_EVENT_NAME": event,
            "STORAGE": storage,
            "SUITE_OVERWRITE": suite_overwrite,
            "GITHUB_OUTPUT": str(gh_output),
        },
    )
    assert gh_output.read_text(encoding="utf-8").strip() == f"name={expected}"


def test_collect_save_and_compare_contracts():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    steps = _job_steps(collect)
    summarize_idx = next(i for i, s in enumerate(steps) if s.get("id") == "summarize")
    save_idx = next(i for i, s in enumerate(steps) if s.get("id") == "save_results")
    assert summarize_idx < save_idx

    summarize_step = steps[summarize_idx]
    assert summarize_step.get("continue-on-error") is True
    assert "!cancelled()" in str(summarize_step.get("if", ""))
    assert "steps.download_artifacts.outcome == 'success'" in str(summarize_step.get("if", ""))

    save_step = steps[save_idx]
    assert "!cancelled()" in str(save_step.get("if", ""))
    assert "steps.download_artifacts.outcome == 'success'" in str(save_step.get("if", ""))
    assert "steps.library.outcome == 'success'" in str(save_step.get("if", ""))
    assert save_step["env"]["WORKERS_RESULT"] == "${{ needs.benchmark_workers.result }}"
    assert save_step["env"]["SUMMARIZE_OUTCOME"] == "${{ steps.summarize.outcome }}"
    assert "--require-all-workers" in save_step["run"]
    assert "Refusing to write partial or failed benchmark results to production library asv_results" in save_step["run"]

    analyze_step = _step_by_name(collect, "Analyze benchmark timings")
    analyze_if = str(analyze_step.get("if", ""))
    assert "!cancelled()" in analyze_if
    assert "steps.save_results.outputs.saved == 'true'" in analyze_if

    compare_step = _step_by_name(collect, "Compare PR against master")
    compare_if = str(compare_step.get("if", ""))
    assert "!cancelled()" in compare_if
    assert "github.event_name == 'pull_request'" in compare_if
    assert "steps.save_results.outputs.saved == 'true'" in compare_if

    fail_step = _step_by_name(collect, "Fail if benchmark workers or summary reported issues")
    fail_if = str(fail_step.get("if", ""))
    assert "!cancelled()" in fail_if
    assert "steps.summarize.outcome == 'failure'" in fail_if
    assert "needs.benchmark_workers.result != 'success'" in fail_if
    assert "steps.save_results.outputs.partial == 'true'" in fail_if
    assert "exit 1" in fail_step["run"]


def test_collect_delete_bucket_guard():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    step_names = [s.get("name") for s in _job_steps(collect)]
    assert "Keep test bucket on retryable worker failure" not in step_names

    delete_step = next(s for s in _job_steps(collect) if "arcticdb-asv-data*" in s.get("run", ""))
    delete_if = str(delete_step.get("if", ""))
    assert "always()" in delete_if
    assert "needs.plan_benchmarks.outputs.bucket != ''" in delete_if
    assert "needs.benchmark_workers.result" not in delete_if
    assert "cancelled()" not in delete_if
    assert "github.event_name" not in delete_if
    assert "ARCTICDB_REAL_S3_REGION" not in (delete_step.get("env") or {})
    assert "ARCTICDB_REAL_S3_ENDPOINT" not in (delete_step.get("env") or {})
    assert "https://${ARCTICDB_REAL_S3_ENDPOINT}" in delete_step["run"]
    assert "http://${ARCTICDB_REAL_S3_ENDPOINT}" not in delete_step["run"]
    assert "head-bucket" in delete_step["run"]
    assert "aws s3 rb --force" in delete_step["run"]


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        pytest.param(
            {"library": "asv_results", "workers": "failure", "summarize": "success", "rc": 0, "stdout": ""},
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 0, "require_all": False},
            id="prod-workers-failed",
        ),
        pytest.param(
            {"library": "asv_results", "workers": "success", "summarize": "failure", "rc": 0, "stdout": ""},
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 0, "require_all": False},
            id="prod-summarize-failed",
        ),
        pytest.param(
            {
                "library": "asv_results",
                "workers": "success",
                "summarize": "success",
                "rc": 0,
                "stdout": "Saving abc12345 (2 rows)",
            },
            {"rc": 0, "outputs": {"saved": "true"}, "call_count": 1, "require_all": True},
            id="prod-success",
        ),
        pytest.param(
            {
                "library": "asv_results",
                "workers": "success",
                "summarize": "success",
                "rc": 1,
                "stdout": "Saving abc12345 (2 rows)",
            },
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 1, "require_all": True},
            id="prod-save-rc1",
        ),
        pytest.param(
            {
                "library": "feat_asv_results",
                "workers": "success",
                "summarize": "success",
                "rc": 0,
                "stdout": "Saving abc12345 (2 rows)",
            },
            {"rc": 0, "outputs": {"saved": "true"}, "call_count": 2, "require_all": False},
            id="nonprod-success",
        ),
        pytest.param(
            {
                "library": "feat_asv_results",
                "workers": "failure",
                "summarize": "failure",
                "rc": 1,
                "stdout": "Saving abc12345 (1 rows from 1 workers)",
                "prev_ver": -1,
                "cur_ver": 0,
            },
            {"rc": 0, "outputs": {"saved": "true", "partial": "true"}, "call_count": 3, "require_all": False},
            id="nonprod-partial-saved",
        ),
        pytest.param(
            {
                "library": "feat_asv_results",
                "workers": "failure",
                "summarize": "failure",
                "rc": 1,
                "stdout": "Saving abc12345 (1 rows from 1 workers)",
                "prev_ver": 2,
                "cur_ver": 2,
            },
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 3, "require_all": False},
            id="nonprod-stale-symbol-write-failed",
        ),
        pytest.param(
            {
                "library": "feat_asv_results",
                "workers": "failure",
                "summarize": "failure",
                "rc": 1,
                "stdout": "Saving abc12345 (1 rows from 1 workers)",
                "prev_ver": -1,
                "cur_ver": -1,
            },
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 3, "require_all": False},
            id="nonprod-partial-missing-symbol",
        ),
        pytest.param(
            {
                "library": "feat_asv_results",
                "workers": "failure",
                "summarize": "failure",
                "rc": 1,
                "stdout": "Skipping save for commit abc12345: no benchmark rows reported",
                "prev_ver": -1,
                "cur_ver": 0,
            },
            {"rc": 1, "outputs": {"saved": "false"}, "call_count": 2, "require_all": False},
            id="nonprod-all-empty-skipped",
        ),
        pytest.param(
            {"library": "feat_asv_results", "workers": "failure", "summarize": "failure", "rc": 2, "stdout": "fatal"},
            {"rc": 2, "outputs": {"saved": "false"}, "call_count": 2, "require_all": False},
            id="nonprod-fatal-rc2",
        ),
    ],
)
def test_save_benchmark_results_runtime(tmp_path, case, expected):
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    save_step = _step_by_id(collect, "save_results")

    bin_dir = tmp_path / "bin"
    call_log = tmp_path / "python_calls.log"
    ver_count = tmp_path / "ver_count"
    gh_output = tmp_path / "github_output"
    gh_output.write_text("", encoding="utf-8")
    _write_executable(
        bin_dir / "python",
        f"""
printf '%s\\n' "$*" >> "{call_log}"
if [ "${{1:-}}" = "-" ]; then
  cat >/dev/null
  count=0
  [ -f "{ver_count}" ] && count=$(cat "{ver_count}")
  count=$((count + 1))
  printf '%s' "$count" > "{ver_count}"
  if [ "$count" -eq 1 ]; then
    printf '%s\\n' "{case.get("prev_ver", -1)}"
  else
    printf '%s\\n' "{case.get("cur_ver", -1)}"
  fi
  exit 0
fi
if [ -n "${{STUB_STDOUT:-}}" ]; then
  printf '%s\\n' "$STUB_STDOUT"
fi
exit {case["rc"]}
""",
    )

    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "LIBRARY": case["library"],
        "WORKERS_RESULT": case["workers"],
        "SUMMARIZE_OUTCOME": case["summarize"],
        "WORKERS": "w1,w2",
        "COMMIT": "abc1234567890abcdef1234567890abcdef12345",
        "GITHUB_OUTPUT": str(gh_output),
        "STUB_STDOUT": case["stdout"],
    }
    proc = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", save_step["run"]],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == expected["rc"], proc.stdout + proc.stderr
    assert _parse_github_output(gh_output) == expected["outputs"]

    calls = call_log.read_text(encoding="utf-8").splitlines() if call_log.exists() else []
    assert len(calls) == expected["call_count"], calls
    save_calls = [c for c in calls if "transform_asv_results.py" in c]
    if expected["call_count"]:
        assert len(save_calls) == 1
        assert ("--require-all-workers" in save_calls[0]) is expected["require_all"]


@pytest.mark.parametrize(
    ("bucket", "head_rc", "head_stderr", "expected_rc", "expect_rb", "expect_warning"),
    [
        ("my-other-bucket", 0, "", 1, False, False),
        ("arcticdb-asv-data-123-abcd", 254, "An error occurred (404) when calling HeadBucket", 0, False, False),
        ("arcticdb-asv-data-123-abcd", 254, "NoSuchBucket", 0, False, False),
        ("arcticdb-asv-data-123-abcd", 254, "An error occurred (403) Forbidden", 0, True, True),
        ("arcticdb-asv-data-123-abcd", 0, "", 0, True, False),
    ],
)
def test_delete_test_bucket_runtime(tmp_path, bucket, head_rc, head_stderr, expected_rc, expect_rb, expect_warning):
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    delete_step = _step_by_name(collect, "Delete test bucket")

    bin_dir = tmp_path / "bin"
    aws_log = tmp_path / "aws_calls.log"
    _write_executable(
        bin_dir / "aws",
        f"""
printf '%s\\n' "$*" >> "{aws_log}"
if [ "${{1:-}}" = "s3api" ] && [ "${{2:-}}" = "head-bucket" ]; then
  if [ -n "${{HEAD_STDERR:-}}" ]; then
    printf '%s\\n' "$HEAD_STDERR" >&2
  fi
  exit {head_rc}
fi
exit 0
""",
    )

    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "TEST_BUCKET": bucket,
        "ARCTICDB_REAL_S3_ENDPOINT": "s3.eu-west-1.amazonaws.com",
        "ARCTICDB_REAL_S3_REGION": "eu-west-1",
        "AWS_ACCESS_KEY_ID": "test-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret",
        "HEAD_STDERR": head_stderr,
    }
    proc = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", delete_step["run"]],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == expected_rc, proc.stdout + proc.stderr
    assert ("::warning::" in proc.stdout) is expect_warning

    calls = aws_log.read_text(encoding="utf-8").splitlines() if aws_log.exists() else []
    if bucket != "my-other-bucket":
        assert any("head-bucket" in c for c in calls)
    else:
        assert calls == []
    rb_cmd = f"s3 rb --force --endpoint-url https://s3.eu-west-1.amazonaws.com --region eu-west-1 s3://{bucket}"
    assert any(rb_cmd in c for c in calls) is expect_rb


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        pytest.param(
            {"storage": "GCS", "bucket": ""},
            {"rc": 1, "recreate": False, "copy": False, "warning": False},
            id="unsupported-storage",
        ),
        pytest.param(
            {"storage": "REAL", "bucket": ""},
            {"rc": 1, "recreate": False, "copy": False, "warning": False},
            id="missing-bucket",
        ),
        pytest.param(
            {"storage": "REAL", "bucket": "arcticdb-asv-data-1-abcd", "head_initial_rc": 1, "lifecycle_rc": 0},
            {"rc": 0, "recreate": True, "copy": True, "warning": False},
            id="recreate-bucket-lifecycle-ok",
        ),
        pytest.param(
            {"storage": "REAL", "bucket": "arcticdb-asv-data-1-abcd", "head_initial_rc": 1, "lifecycle_rc": 1},
            {"rc": 0, "recreate": True, "copy": True, "warning": True},
            id="recreate-bucket-lifecycle-warn",
        ),
        pytest.param(
            {"storage": "LMDB", "bucket": "", "result_count": 0},
            {"rc": 1, "recreate": False, "copy": False, "warning": False},
            id="zero-results-rc0",
        ),
        pytest.param(
            {"storage": "LMDB", "bucket": "", "asv_rc": 3, "result_count": 0},
            {"rc": 3, "recreate": False, "copy": False, "warning": False},
            id="zero-results-rc3",
        ),
        pytest.param(
            {"storage": "LMDB", "bucket": "", "result_count": 2},
            {"rc": 1, "recreate": False, "copy": False, "warning": False},
            id="two-results-rc0",
        ),
        pytest.param(
            {"storage": "LMDB", "bucket": "", "result_count": 1},
            {"rc": 0, "recreate": False, "copy": True, "warning": False},
            id="happy-path",
        ),
        pytest.param(
            {"storage": "LMDB", "bucket": "", "asv_rc": 2, "result_count": 1},
            {"rc": 2, "recreate": False, "copy": True, "warning": False},
            id="one-result-nonzero-rc",
        ),
    ],
)
def test_benchmark_worker_run_benchmarks_runtime(tmp_path, case, expected):
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    run_step = _step_by_name(bench, "Run benchmarks")

    commit = "deadbeef1234567890abcdef1234567890abcdef"
    short_commit = commit[:8]
    worker = "w1"
    artifact_name = f"asv-worker-{worker}-{short_commit}"
    bucket = case["bucket"]

    bin_dir = tmp_path / "bin"
    aws_log = tmp_path / "aws_calls.log"
    head_count = tmp_path / "head_count"
    _write_executable(
        bin_dir / "aws",
        f"""
printf '%s\\n' "$*" >> "{aws_log}"
if [ "${{1:-}}" = "s3api" ] && [ "${{2:-}}" = "head-bucket" ]; then
  count=0
  [ -f "{head_count}" ] && count=$(cat "{head_count}")
  count=$((count + 1))
  printf '%s' "$count" > "{head_count}"
  if [ "$count" -eq 1 ]; then
    exit {case.get("head_initial_rc", 0)}
  fi
  exit 0
fi
if [ "${{1:-}}" = "s3api" ] && [ "${{2:-}}" = "put-bucket-lifecycle-configuration" ]; then
  exit {case.get("lifecycle_rc", 0)}
fi
exit 0
""",
    )

    py_stub = tmp_path / "bench_venv" / "bin" / "python"
    _write_executable(
        py_stub,
        f"""
results_dir="python/.asv/results/{worker}"
mkdir -p "$results_dir"
for ((i = 1; i <= {case.get("result_count", 1)}; i++)); do
  printf '{{"ok": true, "idx": %d}}\\n' "$i" > "${{results_dir}}/{short_commit}-run${{i}}.json"
done
exit {case.get("asv_rc", 0)}
""",
    )

    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "WORKER": worker,
        "SUITE": "bench_.*",
        "COMMIT": commit,
        "STORAGE": case["storage"],
        "ARTIFACT_NAME": artifact_name,
        "GITHUB_RUN_ATTEMPT": "2",
        "ARCTICDB_REAL_S3_ACCESS_KEY": "k",
        "ARCTICDB_REAL_S3_SECRET_KEY": "s",
        "ARCTICDB_REAL_S3_ENDPOINT": "s3.eu-west-1.amazonaws.com",
        "ARCTICDB_REAL_S3_REGION": "eu-west-1",
        "ARCTICDB_REAL_S3_BUCKET": bucket,
    }
    proc = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", run_step["run"]],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == expected["rc"], proc.stdout + proc.stderr
    assert ("::warning::" in proc.stdout) is expected["warning"]

    artifact_file = tmp_path / "artifacts" / f"{artifact_name}.json"
    assert artifact_file.exists() is expected["copy"]

    calls = aws_log.read_text(encoding="utf-8").splitlines() if aws_log.exists() else []
    mb_cmd = f"s3 mb --endpoint-url https://s3.eu-west-1.amazonaws.com --region eu-west-1 s3://{bucket}"
    assert any(mb_cmd in c for c in calls) is expected["recreate"]
    lifecycle_calls = [c for c in calls if "put-bucket-lifecycle-configuration" in c]
    if expected["recreate"]:
        assert len(lifecycle_calls) == 1
        assert '"Expiration":{"Days":2}' in lifecycle_calls[0]
        assert '"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}' in lifecycle_calls[0]
        assert sum("head-bucket" in c for c in calls) == 2
    else:
        assert not lifecycle_calls
